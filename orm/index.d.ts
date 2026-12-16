// TypeScript declarations for nusadb-orm — the native NusaDB ORM / query builder.
//
// Generic over a row shape `T`: `orm.model<User>('app_user')` gives a `Model<User>` whose
// `select().all()` resolves to `User[]`, `first()` to `User | null`, and so on. The runtime is
// plain JavaScript; these declarations add no behavior.

import type { Connection, ConnectOptions, Param, Pool, PoolOptions, QueryResult } from 'nusadb';

/** Default row shape when a model is not parameterized. */
export type Row = Record<string, unknown>;

/** Operator object for a `where` condition on a column of value type `V`. */
export interface Operators<V = unknown> {
  gt?: V;
  gte?: V;
  lt?: V;
  lte?: V;
  ne?: V;
  in?: V[];
  notIn?: V[];
  like?: string;
  ilike?: string;
  /** Inclusive range `[low, high]` → `BETWEEN low AND high`. */
  between?: [V, V];
  /** `true` → `IS NULL`, `false` → `IS NOT NULL`. */
  isNull?: boolean;
}

/** A single column condition: a plain value (equality; `null` → `IS NULL`) or an operator object. */
export type Condition<V = unknown> = V | Operators<V>;

/**
 * A `where` map keyed by the row's columns (every entry optional), plus optional `$or`/`$and` group
 * keys whose value is an array of nested clauses combined with `OR`/`AND`. An empty `$or` matches
 * nothing. With a join, `'table.column'` names a column of either table.
 */
export type WhereClause<T> = {
  [K in keyof T]?: Condition<T[K]>;
} & {
  [qualified: `${string}.${string}`]: Condition<any>;
} & {
  $or?: WhereClause<T>[];
  $and?: WhereClause<T>[];
};

/** Sort direction for `orderBy`. */
export type Direction = 'asc' | 'desc' | 'ASC' | 'DESC';

/** A column's NusaDB type name (or any string that maps through to DDL). */
export type ColumnTypeName =
  | 'int'
  | 'bigint'
  | 'text'
  | 'bool'
  | 'boolean'
  | 'float'
  | 'numeric'
  | 'timestamp'
  | 'date'
  | 'time'
  | 'uuid'
  | 'json'
  | (string & {});

/** A piece of SQL to be used as it is; made by {@link sql}. */
export declare class SqlExpression {
  readonly text: string;
  private constructor(text: string);
}

/** Mark SQL to be used as it is, such as the column default `sql('now()')`. Never pass user input. */
export declare function sql(text: string): SqlExpression;

export type ForeignKeyAction = 'no action' | 'restrict' | 'cascade' | 'set null' | 'set default';

/** The column a foreign key refers to. */
export interface Reference {
  table: string | Model<any>;
  /** The schema of `table` when that is a name; a model brings its own. */
  schema?: string;
  /** `'id'` by default. */
  column?: string;
  onDelete?: ForeignKeyAction;
  onUpdate?: ForeignKeyAction;
}

/** A column definition for `model()` / `createTable()`. */
export interface ColumnSpec {
  type: ColumnTypeName;
  notNull?: boolean;
  primaryKey?: boolean;
  /** Let the server number the rows: `true` is `'always'`, which refuses an explicit value. */
  identity?: boolean | 'always' | 'by default';
  /** A literal value, or an expression made with {@link sql}. */
  default?: string | number | bigint | boolean | null | SqlExpression | readonly unknown[] | { readonly [key: string]: unknown };
  unique?: boolean;
  /** A foreign key: a model, a table name (both to the column `id`), or a {@link Reference}. */
  references?: string | Model<any> | Reference;
  index?: boolean;
}

export interface IndexSpec {
  columns: string[];
  unique?: boolean;
  /** By default made of the schema, the table and the columns. */
  name?: string;
}

/** Options of `model()`. */
export interface ModelOptions {
  /** The schema of the table; without it, the server looks the bare name up. */
  schema?: string;
  /** Unique constraints over several columns. */
  unique?: string[][];
  indexes?: IndexSpec[];
}

/** Options of `upsert()` and `upsertMany()`. */
export interface UpsertOptions<T = Row> {
  /** The column(s) of the primary key or unique constraint that decides; by default the model's primary key. */
  on?: (keyof T & string) | Array<keyof T & string>;
  /** The column(s) to overwrite in a stored row; by default all others given, with `[]` none. */
  update?: (keyof T & string) | Array<keyof T & string>;
}

export interface TransactionOptions {
  isolation?: 'read uncommitted' | 'read committed' | 'repeatable read' | 'serializable';
  readOnly?: boolean;
}

/** The `{ column: type }` map: a type name or a full spec per column. */
export type Columns = Record<string, ColumnTypeName | ColumnSpec>;

/** Options for declaring a relation. `localKey` defaults to `'id'`; `foreignKey` is required. */
export interface RelationOptions {
  foreignKey: string;
  localKey?: string;
}

/** Options of `belongsToMany`. */
export interface ThroughOptions {
  /** The table that links the two, as a name or a model. */
  through: string | Model<any>;
  /** Its column that references this model's `localKey`. */
  foreignKey: string;
  /** Its column that references the target's `targetKey`. */
  otherKey: string;
  /** `'id'` by default. */
  localKey?: string;
  /** `'id'` by default. */
  targetKey?: string;
}

/** What happens to a row that another transaction has locked; by default the query fails with `40001`. */
export interface LockOptions {
  /** Leave the row out. */
  skipLocked?: boolean;
  /** Fail with the code `55P03` instead. */
  noWait?: boolean;
}

/** Limits of a statement, past which it is cancelled on the server and rejects. */
export interface StatementOptions {
  /** Milliseconds the statement may run. */
  timeout?: number;
  signal?: AbortSignal;
}

/** A schema diff between a model and the live table (`Model.diffSchema`). */
export interface SchemaDiff {
  /** Whether the table currently exists. */
  exists: boolean;
  /** Model columns absent from the live table (candidates for `ADD COLUMN`). */
  missing: Array<{ name: string; spec: ColumnSpec }>;
  /** Live columns not present in the model (never auto-dropped). */
  extra: string[];
  /** Columns whose live type differs from the model's (never auto-altered). */
  mismatched: Array<{ name: string; modelType: string; liveType: string }>;
  /** Columns that are `NOT NULL` in the model or in the table, but not in both (never auto-altered). */
  mismatchedNotNull: Array<{ name: string; modelNotNull: boolean; liveNotNull: boolean }>;
  /** Names of the declared indexes the table lacks. */
  missingIndexes: string[];
}

/** The additive migration plan for a model (`Model.migrationPlan`). */
export interface MigrationPlan {
  /** The `CREATE TABLE` / `ADD COLUMN` / `CREATE INDEX` statements to run (additive only). */
  statements: string[];
  diff: SchemaDiff;
  /** Names of missing `NOT NULL` columns without a default, added nullable (a `NOT NULL` add would fail on a populated table). */
  relaxedNotNull: string[];
  /** Names of missing identity columns, which cannot be added to an existing table. */
  unsupported: string[];
}

/** The result of applying a migration plan (`Model.syncSchema`). */
export interface SyncResult {
  /** The statements that were executed (empty when the table already matched). */
  applied: string[];
  diff: SchemaDiff;
  relaxedNotNull: string[];
  unsupported: string[];
}

/** A column to select: its name, or `{ alias: name }`. */
export type ProjectedColumn<T = Row> = keyof T | string | { [alias: string]: string };

/** Reads. `all()` returns every matching row; `first()` one (or `null`); `count()` a number. */
export declare class SelectBuilder<T = Row> {
  /** Keep the rows matching this clause; a further call narrows the result (`AND`). */
  where(eq: WhereClause<T>): this;
  /**
   * Restrict the projection (varargs or an array). With `.join()`, `'table.column'` names a column of
   * either table and an object renames it: `.columns('pet.name', { owner: 'account.name' })`.
   */
  columns(...cols: Array<ProjectedColumn<T> | Array<ProjectedColumn<T>>>): this;
  /** Project raw SQL expressions verbatim (aggregates / computed columns under `.groupBy()`). */
  selectRaw(...exprs: Array<string | string[]>): this;
  /** Emit `SELECT DISTINCT`. */
  distinct(): this;
  /** `GROUP BY` these columns; pair with `.selectRaw()` to project the aggregates. */
  groupBy(...cols: Array<keyof T | string | Array<keyof T | string>>): this;
  /** `HAVING <fragment>`; use `?` placeholders for each value in `params`. */
  having(fragment: string, params?: Param[]): this;
  /** Combine via `UNION`; orderBy/limit/offset apply to the whole result, those of `other` to `other`. */
  union(other: SelectBuilder<any>): this;
  /** Combine via `UNION ALL`. */
  unionAll(other: SelectBuilder<any>): this;
  /**
   * Rows present in both queries (`INTERSECT`). It binds tighter than the other set operations:
   * `a.union(b).intersect(c)` is `a` with the rows `b` and `c` share; see `c.intersect(a.union(b))`.
   */
  intersect(other: SelectBuilder<any>): this;
  /** Rows in this query but not `other` (`EXCEPT`). */
  except(other: SelectBuilder<any>): this;
  /**
   * `INNER JOIN <table> ON <on>`; `table` is a name or a model, `on` a raw SQL fragment of
   * table-qualified column references.
   */
  join(table: string | Model<any>, on: string): this;
  /** `LEFT JOIN <table> ON <on>` (see {@link join}). */
  leftJoin(table: string | Model<any>, on: string): this;
  /** `RIGHT JOIN <table> ON <on>` (see {@link join}). */
  rightJoin(table: string | Model<any>, on: string): this;
  /** `FULL JOIN <table> ON <on>` (see {@link join}). */
  fullJoin(table: string | Model<any>, on: string): this;
  /** `CROSS JOIN <table>` (cartesian product; no `ON`). */
  crossJoin(table: string | Model<any>): this;
  orderBy(column: keyof T | string, direction?: Direction): this;
  limit(n: number): this;
  offset(n: number): this;
  /** Eager-load declared relations onto each row (varargs or an array of relation names). */
  include(...names: Array<string | string[]>): this;
  /** Lock the selected rows until the transaction ends; only inside a transaction. */
  forUpdate(options?: LockOptions): this;
  /** Like `forUpdate()`, but others may lock the rows with `forShare()` too. */
  forShare(options?: LockOptions): this;
  /** Limit each statement of this query by a timeout or an AbortSignal. */
  options(options: StatementOptions): this;
  /** Iterate over the rows, fetching `batchSize` (1000 by default) at a time. The connection runs nothing else until the loop ends. */
  stream(options?: { batchSize?: number }): AsyncGenerator<T, void, undefined>;
  all(): Promise<T[]>;
  first(): Promise<T | null>;
  /** The number of rows of this query, without its `limit`/`offset`. */
  count(): Promise<number>;
  /**
   * Sum of a column, or `null` when there are no rows: a number when a number holds it exactly, else a
   * `bigint` for a whole sum and the decimal text for any other.
   */
  sum(column: keyof T | string): Promise<number | bigint | string | null>;
  /** Arithmetic mean of a column as the nearest number, or `null` when there are no rows. */
  avg(column: keyof T | string): Promise<number | null>;
  /** Minimum of a column (typed by the server), or `null` when there are no rows. */
  min(column: keyof T | string): Promise<unknown>;
  /** Maximum of a column (typed by the server), or `null` when there are no rows. */
  max(column: keyof T | string): Promise<unknown>;
}

/** Insert builder; awaiting it runs the statement and resolves to the inserted row (or `null`). */
export interface InsertBuilder<T = Row> extends Promise<T | null> {
  /** Limit the statement by a timeout or an AbortSignal. */
  options(options: StatementOptions): this;
}

/** The same for an array of rows, resolving to the rows written; the limits hold for each statement. */
export interface InsertManyBuilder<T = Row> extends Promise<T[]> {
  options(options: StatementOptions): this;
}

/**
 * Update builder; set `where()` then await to run, resolving to the updated rows. Without a condition
 * it is refused, unless `all()` asks for every row.
 */
export interface UpdateBuilder<T = Row> extends Promise<T[]> {
  where(eq: WhereClause<T>): this;
  /** Allow the statement to run without a condition, on every row of the table. */
  all(): this;
  /** Limit the statement by a timeout or an AbortSignal. */
  options(options: StatementOptions): this;
}

/**
 * Delete builder; set `where()` then await to run, resolving to the deleted rows. Without a condition
 * it is refused, unless `all()` asks for every row.
 */
export interface DeleteBuilder<T = Row> extends Promise<T[]> {
  where(eq: WhereClause<T>): this;
  /** Allow the statement to run without a condition, on every row of the table. */
  all(): this;
  /** Limit the statement by a timeout or an AbortSignal. */
  options(options: StatementOptions): this;
}

/** A table mapping. Parameterize with the row shape: `orm.model<User>('app_user')`. */
export declare class Model<T = Row> {
  readonly table: string;
  readonly schema: string | null;
  readonly columns: Columns;
  select(): SelectBuilder<T>;
  /** Insert one row; a column left out gets its default. */
  insert(data: Partial<T> | Record<string, Param>): InsertBuilder<T>;
  /** Insert an array of rows, all of them or none, and return them in order. */
  insertMany(rows: ReadonlyArray<Partial<T> | Record<string, Param>>): InsertManyBuilder<T>;
  /** Insert a row, or update the stored one with the same key; `null` when that is left as it is. */
  upsert(data: Partial<T> | Record<string, Param>, options?: UpsertOptions<T>): InsertBuilder<T>;
  /** The same for an array of rows with the same columns; resolves to the rows written. */
  upsertMany(rows: ReadonlyArray<Partial<T> | Record<string, Param>>, options?: UpsertOptions<T>): InsertManyBuilder<T>;
  update(data: Partial<T> | Record<string, Param>): UpdateBuilder<T>;
  delete(): DeleteBuilder<T>;
  /** The `CREATE TABLE` SQL for this model's columns. */
  createTableSql(options?: { ifNotExists?: boolean }): string;
  /** The `CREATE INDEX` statements for this model's indexes. */
  createIndexSql(options?: { ifNotExists?: boolean }): string[];
  /** Create the table with its indexes. */
  createTable(options?: { ifNotExists?: boolean }): Promise<void>;
  dropTable(options?: { ifExists?: boolean }): Promise<void>;
  /** Compare the model's columns against the live table via `information_schema`. */
  diffSchema(): Promise<SchemaDiff>;
  /** The additive statements (CREATE / ADD COLUMN / CREATE INDEX) to align the live table with the model. */
  migrationPlan(): Promise<MigrationPlan>;
  /** Apply the additive migration plan; a no-op when the table already matches. */
  syncSchema(): Promise<SyncResult>;
  /** This model's `foreignKey` references `target`'s `localKey` (default `'id'`). */
  belongsTo(name: string, target: Model<any>, opts: RelationOptions): this;
  /** `target`'s `foreignKey` references this model's `localKey` (default `'id'`); value is an array. */
  hasMany(name: string, target: Model<any>, opts: RelationOptions): this;
  /** Like `hasMany` but the value is a single row or `null`. */
  hasOne(name: string, target: Model<any>, opts: RelationOptions): this;
  /** Many rows of this model go with many of `target`, linked by the table `through`; value is an array. */
  belongsToMany(name: string, target: Model<any>, opts: ThroughOptions): this;
  /** Lazily load a declared relation onto already-fetched row(s), in place; returns the same row(s). */
  loadRelated<R extends T | T[]>(rowsOrRow: R, name: string): Promise<R>;
}

/** The ORM, on one NusaDB connection or on a pool of them. */
export declare class Orm {
  constructor(source: Connection | Pool);
  /** The connection. An `Orm` on a pool has one only inside a transaction, and throws otherwise. */
  readonly conn: Connection;
  /** The pool, or `null` for an `Orm` on one connection. */
  readonly pool: Pool | null;
  static connect(options?: ConnectOptions): Promise<Orm>;
  /** An `Orm` on a pool: statements and transactions run at the same time, each on its own connection. */
  static pool(options?: PoolOptions): Orm;
  model<T = Row>(table: string, columns?: Columns, options?: ModelOptions): Model<T>;
  /** Run a raw SQL statement (escape hatch); returns the underlying driver result. */
  raw(sql: string, params?: Param[], options?: StatementOptions): Promise<QueryResult>;
  /**
   * Run `work` in a transaction: COMMIT on success, ROLLBACK if it throws. Inside another transaction
   * it is a savepoint of that one, which sets the options. Without a pool, it waits while an unrelated
   * one is open on the connection.
   */
  transaction<R>(work: (tx: Orm) => Promise<R>, options?: TransactionOptions): Promise<R>;
  close(): Promise<void>;
}

/** One versioned schema migration. */
export interface Migration {
  version: string;
  up(orm: Orm): Promise<void> | void;
  down?(orm: Orm): Promise<void> | void;
}

export interface MigratorOptions {
  /** Bookkeeping table name (default `schema_migrations`); must not start with `nusadb_`. */
  table?: string;
}

export interface MigrationStatus {
  version: string;
  applied: boolean;
}

/** Versioned schema migration runner. */
export declare class Migrator {
  constructor(orm: Orm, migrations: Migration[], options?: MigratorOptions);
  /** Apply every pending migration in version order; returns the versions applied this run. */
  migrate(): Promise<string[]>;
  /** Roll back the last `steps` applied migrations (default 1), newest first. */
  rollback(steps?: number): Promise<string[]>;
  /** Each known migration with whether it has been applied, in version order. */
  status(): Promise<MigrationStatus[]>;
}

/** Quote an SQL identifier (double-quote, doubling embedded quotes). */
export declare function quoteIdent(name: string): string;

/** Quote an SQL string literal (single-quote, doubling embedded quotes). */
export declare function quoteString(value: unknown): string;
