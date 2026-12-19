// TypeScript declarations for the nusadb Node.js driver.

import type { EventEmitter } from 'events';
import type { ConnectionOptions as TlsConnectionOptions } from 'tls';

/** How `query()` returns a row: an array of cells, or an object keyed by column name (of two columns
 * with one name, the last is kept). */
export type RowMode = 'array' | 'object';

export interface Notice {
  /** `NOTICE`, `WARNING` or `INFO`. */
  severity: string;
  /** A 5-character SQLSTATE; `00000` when the notice reports nothing wrong. */
  code: string;
  message: string;
}

export interface ConnectOptions {
  /** `nusadb://user:password@host:port/database`, with the optional parameters `tls` (`true`, `false`
   * or `skip-verify`), `autocommit`, `connectTimeout`, `queryTimeout` and `rowMode`. The other options
   * given win over the URL. */
  url?: string;
  host?: string;
  port?: number;
  user?: string;
  database?: string;
  password?: string | null;
  /** TLS options passed to `tls.connect`; omit for a plaintext connection. */
  tls?: TlsConnectionOptions | null;
  /**
   * When `true` (the default), the server runs each statement on its own implicit transaction. When
   * `false`, a transaction is opened lazily before the first statement and ended by
   * {@link Connection.commit} / {@link Connection.rollback}.
   */
  autocommit?: boolean;
  /** Milliseconds to wait for the connection to open and authenticate; `0` (the default) waits
   * without a limit. */
  connectTimeout?: number;
  /** Milliseconds a statement may run before it is cancelled; `0` (the default) sets no limit. */
  queryTimeout?: number;
  /** The form of the rows, unless a call says otherwise; `'array'` by default. */
  rowMode?: RowMode;
  /** Called with each notice the server sends, also on the connections of a pool. */
  onNotice?: ((notice: Notice) => void) | null;
}

export interface ExecuteOptions {
  rowMode?: RowMode;
  /** Milliseconds the statement may run; past it, it is cancelled and rejects with the code `ETIMEDOUT`. */
  timeout?: number;
  /** Cancels the statement when it is aborted. */
  signal?: AbortSignal;
}

export interface StreamOptions {
  rowMode?: RowMode;
  /** Rows fetched at a time; 1000 by default. */
  batchSize?: number;
}

export interface TransactionOptions {
  isolation?: 'read uncommitted' | 'read committed' | 'repeatable read' | 'serializable';
  readOnly?: boolean;
}

/** An output column. A property the server does not tell is `null`. */
export interface Field {
  name: string;
  type: string | null;
  /** The type of an `ARRAY` column's elements. */
  elementType: string | null;
  /** Of a `NUMERIC(precision, scale)`. */
  precision: number | null;
  scale: number | null;
  /** The declared length of a text or bit type, or the dimension of a `VECTOR`. */
  length: number | null;
  nullable: boolean | null;
  /** Whether the source column generates its values. */
  identity: boolean | null;
  /** The table column the output reads as it is. */
  source: { schema: string; table: string; column: string } | null;
}

/**
 * A parameter value. An array binds as a SQL array (as JSON for a JSON parameter) and a plain object
 * as JSON. A `Date` is an instant; for a `TIMESTAMP` or `DATE`, which have no zone, it is written
 * as local time.
 */
export type Param =
  | string
  | number
  | bigint
  | boolean
  | Buffer
  | Uint8Array
  | Date
  | readonly unknown[]
  | { readonly [key: string]: unknown }
  | null
  | undefined;

/**
 * A decoded cell value. The driver decodes each cell to its natural JS type by the column's
 * protocol 1.1 type tag: `BOOL` → boolean, `INT` → number (or `bigint` beyond the safe-integer
 * range), `FLOAT` → number, `DATE`/`TIMESTAMP`/`TIMESTAMPTZ` → `Date`, `JSON` → parsed value,
 * `ARRAY` → array, `BYTEA` → `Buffer`; `NUMERIC`/`UUID`/`TIME`/`INTERVAL`/`TEXT` stay strings.
 * `null` is SQL NULL.
 */
export type Cell =
  | string
  | number
  | bigint
  | boolean
  | Buffer
  | Date
  | unknown[]
  | Record<string, unknown>
  | null;

export interface QueryResult<R = Cell[]> {
  /** Output column names (empty for a non-row statement). */
  columns: string[];
  /**
   * Per-column type name, parallel to `columns` (protocol 1.1). A canonical name such as
   * `'INT'` / `'TEXT'` / `'TIMESTAMP'`, or `null` when the server answered with the untyped
   * (1.0) row description.
   */
  columnTypes: Array<string | null>;
  /** What the server tells about each output column. */
  fields: Field[];
  /** Rows of decoded cells (see {@link Cell}), or objects under `rowMode: 'object'`. */
  rows: R[];
  /** Row count for SELECT, affected count for DML, or null. */
  rowCount: number | null;
  /** The server's command tag (e.g. "SELECT 3", "INSERT 1"). */
  command: string | null;
  /** The result of every statement, when the SQL held several; the fields above are the last one's. */
  results?: QueryResult<R>[];
}

export interface Notification {
  pid: number;
  channel: string;
  payload: string;
}

export interface PreparedStatement {
  readonly name: string;
  execute<R = Cell[]>(params?: Param[], options?: ExecuteOptions): Promise<QueryResult<R>>;
  /** Free the statement on the server. */
  close(): Promise<void>;
}

export declare class NusaError extends Error {
  readonly code: string;
  readonly sqlMessage: string;
}

export declare class Connection extends EventEmitter {
  static connect(options?: ConnectOptions | string): Promise<Connection>;
  readonly backendKey: { pid: number; secret: number } | null;
  query<R = Cell[]>(sql: string, params?: Param[] | null, options?: ExecuteOptions): Promise<QueryResult<R>>;
  /** Iterate over the rows of a statement, fetching them in batches. The connection runs nothing else
   * until the loop ends. */
  stream<R = Cell[]>(sql: string, params?: Param[] | null, options?: StreamOptions): AsyncGenerator<R, void, undefined>;
  /** Ask the server to cancel the running statement, which then rejects with the code `57014`. */
  cancel(): Promise<void>;
  /** Run `work` in a transaction: COMMIT when it resolves, ROLLBACK when it rejects. */
  transaction<T>(work: (conn: Connection) => Promise<T>, options?: TransactionOptions): Promise<T>;
  prepare(sql: string): Promise<PreparedStatement>;
  /** Run `sql` once per parameter set, pipelined. Outside a transaction in autocommit mode the call is one
   * transaction: when it rejects, none of the sets is applied. That transaction runs again from the
   * first set after a write conflict or deadlock (`40001`, `40P01`), up to 50 more times. */
  executeMany(sql: string, paramSets: Param[][]): Promise<{ rowCount: number; counts: number[] }>;
  /** Bulk-load through `COPY ... FROM STDIN`; resolves to the number of rows loaded. */
  copyIn(
    sql: string,
    data: Uint8Array | string | Iterable<Uint8Array | string> | AsyncIterable<Uint8Array | string>
  ): Promise<number>;
  /** Bulk-export through `COPY ... TO STDOUT`. */
  copyOut(sql: string): Promise<{ rowCount: number; data: Buffer }>;
  /** The same, written to `destination` as the rows arrive. */
  copyOut(sql: string, destination: NodeJS.WritableStream): Promise<{ rowCount: number; data: null }>;
  /** Commit the current transaction (no-op in autocommit mode or with no open transaction). Rejects
   * when a statement of the transaction had failed: the server then rolls it back. */
  commit(): Promise<void>;
  /** Roll back the current transaction (no-op in autocommit mode or with no open transaction). */
  rollback(): Promise<void>;
  savepoint(name: string): Promise<void>;
  rollbackToSavepoint(name: string): Promise<void>;
  releaseSavepoint(name: string): Promise<void>;
  listen(channel: string): Promise<void>;
  /** Stop listening on `channel`, or on every channel when it is omitted. */
  unlisten(channel?: string | null): Promise<void>;
  notify(channel: string, payload?: string | null): Promise<void>;
  /** Return and clear the notifications already received. */
  notifications(): Notification[];
  /** Wait for the next notification; `null` on timeout. A `timeoutMs` of `null` waits without a limit. */
  poll(timeoutMs?: number | null): Promise<Notification | null>;
  /** Whether the connection can still run statements. */
  readonly isOpen: boolean;
  on(event: 'notice', listener: (notice: Notice) => void): this;
  /** With a listener, notifications are no longer kept for `poll()` and `notifications()`. */
  on(event: 'notification', listener: (notification: Notification) => void): this;
  on(event: 'close', listener: (reason: Error) => void): this;
  close(): Promise<void>;
}

export interface PoolOptions extends ConnectOptions {
  maxSize?: number;
}

export declare class Pool {
  constructor(options?: PoolOptions | string);
  readonly idleCount: number;
  acquire(): Promise<Connection>;
  release(conn: Connection): void;
  withConnection<T>(fn: (conn: Connection) => Promise<T>): Promise<T>;
  query<R = Cell[]>(sql: string, params?: Param[] | null, options?: ExecuteOptions): Promise<QueryResult<R>>;
  /** Run `work` in a transaction on a connection of its own. */
  transaction<T>(work: (conn: Connection) => Promise<T>, options?: TransactionOptions): Promise<T>;
  close(): Promise<void>;
}

export declare function connect(options?: ConnectOptions | string): Promise<Connection>;
