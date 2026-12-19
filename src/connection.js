'use strict';

const { EventEmitter } = require('events');
const net = require('net');
const tls = require('tls');
const {
  encode, Reader, B, AUTH, ARRAY_OF, HEADER_LEN, MAX_FRAME_LEN, SCRAM_MECHANISM, typeName,
} = require('./protocol');
const scram = require('./scram');
const { encodeParam, needsType, declaredTypes } = require('./params');
const { readOptions } = require('./url');

// Received bytes that may wait for a slow reader before the socket is paused.
const MAX_QUEUED = 4 * 1024 * 1024;
// Parameter sets that executeMany() sends before it reads the answers.
const BATCH_SETS = 500;
// The statements that open and commit the transaction of an executeMany() that brings its own.
const BEGIN_FRAMES = Buffer.concat([encode.parse('', 'BEGIN'), encode.bind('', '', []), encode.execute('', 0)]);
const COMMIT_FRAMES = Buffer.concat([encode.parse('', 'COMMIT'), encode.bind('', '', []), encode.execute('', 0)]);
// An executeMany that brought its own transaction runs again from its first set when that transaction
// lost a write conflict or a deadlock, as the server retries a single statement in autocommit mode,
// with the server's budget and pause: up to 50 more attempts, each after a random wait below 0.2 ms
// doubled per attempt and capped at 5 ms.
const BATCH_RETRIES = 50;
const RETRYABLE = new Set(['40001', '40P01']);
const retryPause = (attempt) =>
  new Promise((resolve) => setTimeout(resolve, Math.random() * Math.min(0.2 * 2 ** Math.min(attempt, 5), 5)));
const COPY_CHUNK = 64 * 1024;
// How long a cancelled statement may take to stop before the connection is given up.
const CANCEL_GRACE_MS = 5000;
const CANCEL_RETRY_MS = 250;

const ISOLATION_LEVELS = ['read uncommitted', 'read committed', 'repeatable read', 'serializable'];

/** A server error carrying a 5-character SQLSTATE (docs/wire-protocol.md §14). */
class NusaError extends Error {
  constructor(code, message) {
    super(`${code}: ${message}`);
    this.name = 'NusaError';
    this.code = code;
    this.sqlMessage = message;
  }
}

/** Reads length-delimited frames off a socket and hands them out one at a time. `onFrame` sees each
 * frame first and returns true to keep it from the queue. */
class FrameReader {
  constructor(socket, onFrame) {
    this._onFrame = onFrame;
    this.onFail = null;
    this._socket = socket;
    this._chunks = [];
    this._size = 0;
    // Bytes needed before another frame can be complete.
    this._need = HEADER_LEN;
    this._queued = 0;
    this._queue = [];
    this._waiters = [];
    this._error = null;
    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('error', (e) => this._fail(e));
    socket.on('close', () => this._fail(new Error('nusadb: connection closed')));
  }

  _onData(chunk) {
    this._chunks.push(chunk);
    this._size += chunk.length;
    if (this._size < this._need) return;
    let buf = this._chunks.length === 1 ? this._chunks[0] : Buffer.concat(this._chunks, this._size);
    this._need = HEADER_LEN;
    while (buf.length >= HEADER_LEN) {
      const total = buf.readUInt32BE(1);
      if (total < HEADER_LEN || total > MAX_FRAME_LEN) {
        this._fail(new Error(`nusadb: invalid frame length ${total}`));
        this._socket.destroy();
        return;
      }
      if (buf.length < total) {
        this._need = total;
        break;
      }
      const msg = { type: buf[0], payload: Buffer.from(buf.subarray(HEADER_LEN, total)) };
      buf = buf.subarray(total);
      if (this._onFrame(msg)) continue;
      const waiter = this._waiters.shift();
      if (waiter) {
        waiter.resolve(msg);
      } else {
        this._queue.push(msg);
        this._queued += msg.payload.length;
      }
    }
    this._chunks = buf.length ? [buf] : [];
    this._size = buf.length;
    if (this._queued > MAX_QUEUED) this._socket.pause();
  }

  /** Whether a frame waits to be read. */
  get hasFrame() {
    return this._queue.length > 0;
  }

  _fail(err) {
    if (this._error) return;
    this._error = err;
    for (const w of this._waiters) w.reject(err);
    this._waiters = [];
    if (this.onFail) this.onFail(err);
  }

  get error() {
    return this._error;
  }

  read() {
    if (this._queue.length) {
      const msg = this._queue.shift();
      this._queued -= msg.payload.length;
      if (this._queued <= MAX_QUEUED / 2 && this._socket.isPaused()) this._socket.resume();
      return Promise.resolve(msg);
    }
    if (this._error) return Promise.reject(this._error);
    return new Promise((resolve, reject) => this._waiters.push({ resolve, reject }));
  }
}

/** Quotes a savepoint identifier so an arbitrary name is emitted safely; the server folds a quoted
 * identifier to its literal value, so the same quoting matches across SAVEPOINT/ROLLBACK/RELEASE. */
function quoteIdentifier(name) {
  if (typeof name !== 'string') {
    throw new TypeError('nusadb: savepoint name must be a string');
  }
  return `"${name.replace(/"/g, '""')}"`;
}

/** Quotes a string as a SQL literal (`'…'`, doubling `'`) — used for a NOTIFY payload. */
function quoteLiteral(text) {
  return `'${String(text).replace(/'/g, "''")}'`;
}

/** Decode a NotificationResponse body: `[pid:u32][channel:str][payload:str]`. */
function decodeNotification(r) {
  return { pid: r.u32(), channel: r.str(), payload: r.str() };
}

/** Decode the BYTEA text form `\x<hex>` to a Buffer. */
function decodeBytea(text) {
  return Buffer.from(text.startsWith('\\x') ? text.slice(2) : text, 'hex');
}

function decodeBool(text) {
  if (text === 'true' || text === 't' || text === '1') return true;
  if (text === 'false' || text === 'f' || text === '0') return false;
  throw new Error('not a bool');
}

function decodeInt(text) {
  const n = Number(text);
  // A 64-bit value beyond JS's safe-integer range becomes a BigInt to avoid silent precision loss;
  // BigInt() throws on a non-integer, so the caller falls back to the raw text.
  return Number.isSafeInteger(n) ? n : BigInt(text);
}

function decodeFloat(text) {
  const n = Number(text);
  if (Number.isNaN(n) && text !== 'NaN') throw new Error('not a float');
  return n;
}

function decodeTimestamp(text) {
  // Make the wire text ISO-parseable: space -> 'T', and pad a bare +HH offset to +HH:00.
  const iso = text.replace(' ', 'T').replace(/([+-]\d{2})$/, '$1:00');
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) throw new Error('not a date');
  return d;
}

function decodeDate(text) {
  const d = new Date(text);
  if (Number.isNaN(d.getTime())) throw new Error('not a date');
  return d;
}

/** Parse a SQL array literal (`{a,b,c}`, possibly nested, quoted, or with `NULL`) to a JS
 * array of strings; a quoted element is
 * unescaped and an unquoted `NULL` becomes `null`. */
function parseArray(text) {
  let pos = 0;
  function parseList() {
    if (text[pos] !== '{') throw new Error('not an array');
    pos += 1;
    const items = [];
    if (text[pos] === '}') {
      pos += 1;
      return items;
    }
    for (;;) {
      const ch = text[pos];
      if (ch === '{') items.push(parseList());
      else if (ch === '"') items.push(parseQuoted());
      else items.push(parseUnquoted());
      const sep = text[pos];
      if (sep === ',') {
        pos += 1;
        continue;
      }
      if (sep === '}') {
        pos += 1;
        break;
      }
      throw new Error('malformed array');
    }
    return items;
  }
  function parseQuoted() {
    pos += 1; // opening quote
    let out = '';
    while (text[pos] !== '"') {
      if (pos >= text.length) throw new Error('unterminated array element');
      if (text[pos] === '\\') pos += 1;
      out += text[pos];
      pos += 1;
    }
    pos += 1; // closing quote
    return out;
  }
  function parseUnquoted() {
    const start = pos;
    while (pos < text.length && text[pos] !== ',' && text[pos] !== '}') pos += 1;
    const token = text.slice(start, pos);
    return token === 'NULL' ? null : token;
  }
  const result = parseList();
  if (pos !== text.length) throw new Error('trailing array data');
  return result;
}

// Maps a RowDescriptionTyped type name (protocol 1.1) to the function that turns wire text into a
// typed JS value, following mainstream Node SQL driver conventions. NUMERIC, UUID, TIME/TIMETZ, INTERVAL, and
// TEXT stay strings (no lossless native JS type); BYTES is handled separately in `decodeCell`.
const DECODERS = {
  BYTES: decodeBytea,
  BOOL: decodeBool,
  INT: decodeInt,
  FLOAT: decodeFloat,
  JSON: JSON.parse,
  DATE: decodeDate,
  TIMESTAMP: decodeTimestamp,
  TIMESTAMPTZ: decodeTimestamp,
};

function decodeText(text, type) {
  const decoder = DECODERS[type];
  if (!decoder) return text;
  try {
    return decoder(text);
  } catch {
    return text;
  }
}

function decodeElements(items, type) {
  return items.map((item) => {
    if (item === null) return null;
    return Array.isArray(item) ? decodeElements(item, type) : decodeText(item, type);
  });
}

/** Decode one text-format field into a typed JS value by its column's type (`null` for SQL NULL). A
 * value that does not parse as its type falls back to the raw text, so an unexpected form never
 * throws mid-decode. */
function decodeCell(cell, field) {
  if (cell === null) return null;
  const text = cell.toString('utf8');
  if (!field) return text;
  if (field.type !== 'ARRAY') return decodeText(text, field.type);
  try {
    return decodeElements(parseArray(text), field.elementType);
  } catch {
    return text;
  }
}

/** Read the output columns of a row description, in any of its three forms. */
function readFields(type, r) {
  const fields = [];
  const n = r.u16();
  for (let i = 0; i < n; i += 1) {
    const field = {
      name: r.str(),
      type: null,
      elementType: null,
      precision: null,
      scale: null,
      length: null,
      nullable: null,
      identity: null,
      source: null,
    };
    if (type !== B.ROW_DESCRIPTION) {
      const tag = r.u8();
      field.type = typeName(tag);
      if (tag & ARRAY_OF) field.elementType = typeName(tag & 0x7f);
    }
    if (type === B.ROW_DESCRIPTION_META) readMeta(field, r);
    fields.push(field);
  }
  return fields;
}

function readMeta(field, r) {
  const length = r.u16();
  const end = r.pos + length;
  const modifier = r.i32();
  if (modifier >= 0) {
    if (field.type === 'NUMERIC') {
      field.precision = modifier >> 16;
      field.scale = modifier & 0xffff;
    } else {
      field.length = modifier;
    }
  }
  const flags = r.u8();
  field.nullable = [null, false, true, null][flags & 0b11];
  const [schema, table, column] = [r.str(), r.str(), r.str()];
  // An expression has no source column, so nothing says whether it is an identity.
  if (table) {
    field.source = { schema, table, column };
    field.identity = (flags & 0b100) !== 0;
  }
  // A later revision may append fields.
  r.pos = end;
}

/** Open the socket to the server; `onConnect` runs once it can carry frames. */
function openSocket(opts, onConnect) {
  const socket = opts.tls
    ? tls.connect({ host: opts.host, port: opts.port, ...opts.tls }, onConnect)
    : net.connect({ host: opts.host, port: opts.port }, onConnect);
  // Disable Nagle's algorithm: this is a request/response protocol, so
  // coalescing small frames only adds delayed-ACK latency per round-trip.
  socket.setNoDelay(true);
  return socket;
}

function abortError(signal) {
  if (signal.reason !== undefined) return signal.reason;
  const err = new Error('nusadb: the statement was aborted');
  err.name = 'AbortError';
  err.code = 'ABORT_ERR';
  return err;
}

function beginSql({ isolation, readOnly } = {}) {
  let sql = 'BEGIN';
  if (isolation !== undefined) {
    const level = String(isolation).toLowerCase();
    if (!ISOLATION_LEVELS.includes(level)) {
      throw new TypeError(`nusadb: unknown isolation level "${isolation}"`);
    }
    sql += ` ISOLATION LEVEL ${level.toUpperCase()}`;
  }
  if (readOnly !== undefined) sql += readOnly ? ' READ ONLY' : ' READ WRITE';
  return sql;
}

/**
 * One authenticated connection to a NusaDB server. Events: `notice` (`{ severity, code, message }`),
 * `notification` (`{ pid, channel, payload }`; with a listener, notifications are not kept for
 * poll()) and `close` (the reason, as an Error).
 */
class Connection extends EventEmitter {
  constructor(socket, options) {
    super();
    this._socket = socket;
    this._reader = new FrameReader(socket, (msg) => this._intercept(msg));
    this._reader.onFail = (err) => {
      this._failPolls(err);
      this._emitLater('close', err);
    };
    this._options = options;
    // One statement uses the wire at a time: each waits for the ones called before it.
    this._tail = Promise.resolve();
    this._active = 0;
    // The transaction state of the last ReadyForQuery: 'I' idle, 'T' in a transaction, 'E' failed.
    this._txStatus = 'I';
    // What a pool has to undo before another user gets this connection.
    this._settingsChanged = false;
    this._listening = false;
    this._polls = [];
    // A stream() holds the connection until it is read to its end.
    this._streaming = false;
    this._counter = 0;
    this.backendKey = null;
    // When `autocommit` is false, a transaction is opened lazily (BEGIN) before the first statement
    // and ended by commit()/rollback(). In autocommit mode the server runs each statement on its own.
    this._inTxn = false;
    // Async LISTEN/NOTIFY messages received while reading other responses; drained by notifications().
    this._notifications = [];
  }

  /** Open, handshake, and authenticate. Returns a ready Connection. */
  static connect(options = {}) {
    let given;
    try {
      given = readOptions(options);
      checkRowMode(given.rowMode);
    } catch (err) {
      return Promise.reject(err);
    }
    const opts = {
      host: '127.0.0.1',
      port: 5678,
      user: 'nusa-root',
      database: 'nusadb',
      password: 'nusa-root',
      tls: null,
      autocommit: true,
      connectTimeout: 0,
      queryTimeout: 0,
      rowMode: 'array',
      onNotice: null,
      ...given,
    };
    return new Promise((resolvePromise, rejectPromise) => {
      let timer = null;
      const resolve = (conn) => {
        clearTimeout(timer);
        resolvePromise(conn);
      };
      const reject = (err) => {
        clearTimeout(timer);
        rejectPromise(err);
      };
      const onError = (e) => reject(e);
      const socket = openSocket(opts, onConnect);
      socket.once('error', onError);
      if (opts.connectTimeout > 0) {
        timer = setTimeout(() => {
          const err = new Error(`nusadb: no connection within ${opts.connectTimeout} ms`);
          err.code = 'ETIMEDOUT';
          reject(err);
          // Destroying a socket that is still connecting may raise an error nobody waits for.
          socket.on('error', () => {});
          socket.destroy();
        }, opts.connectTimeout);
      }
      function onConnect() {
        socket.removeListener('error', onError);
        const conn = new Connection(socket, opts);
        conn._handshake().then(() => resolve(conn)).catch((err) => {
          socket.destroy();
          reject(err);
        });
      }
    });
  }

  _send(frame) {
    this._socket.write(frame);
  }

  /** Run `work` once every earlier statement on this connection has had its whole answer. */
  _exclusive(work) {
    if (this._streaming) {
      return Promise.reject(
        new Error('nusadb: read the stream to its end before running another statement on this connection')
      );
    }
    this._active += 1;
    const run = this._tail.then(work);
    const done = () => {
      this._active -= 1;
    };
    this._tail = run.then(done, done);
    return run;
  }

  /** Emit outside the frame loop, which a listener that throws must not interrupt. */
  _emitLater(event, value) {
    process.nextTick(() => this.emit(event, value));
  }

  /**
   * Run `work` as _exclusive() does, within the limits in `options`: `timeout` in milliseconds from
   * the moment it starts, and an AbortSignal. Past a limit the statement is cancelled on the server.
   */
  _limited(options, work) {
    const { timeout = this._options.queryTimeout, signal } = options;
    if (!timeout && !signal) return this._exclusive(work);
    return this._exclusive(async () => {
      if (signal && signal.aborted) throw abortError(signal);
      let stopped = null;
      let running = true;
      let wake = null;
      let cancelling = null;
      let grace = null;
      const cancelUntilDone = async () => {
        // One call may run several statements, and a request that falls between two cancels neither.
        while (running) {
          await this.cancel().catch(() => {});
          if (!running) return;
          await new Promise((resolve) => {
            const retry = setTimeout(resolve, CANCEL_RETRY_MS);
            wake = () => {
              clearTimeout(retry);
              resolve();
            };
          });
        }
      };
      const stop = (err) => {
        if (stopped) return;
        stopped = { err };
        grace = setTimeout(() => this._socket.destroy(), CANCEL_GRACE_MS);
        cancelling = cancelUntilDone();
      };
      const onAbort = () => stop(abortError(signal));
      const timer = timeout
        ? setTimeout(() => {
          const err = new Error(`nusadb: the statement ran longer than ${timeout} ms`);
          err.code = 'ETIMEDOUT';
          stop(err);
        }, timeout)
        : null;
      if (signal) signal.addEventListener('abort', onAbort, { once: true });
      try {
        return await work();
      } catch (err) {
        if (stopped && (err.code === '57014' || !this.isOpen)) throw stopped.err;
        throw err;
      } finally {
        running = false;
        clearTimeout(timer);
        clearTimeout(grace);
        if (signal) signal.removeEventListener('abort', onAbort);
        if (wake) wake();
        // A request still on its way would cancel the next statement.
        await cancelling;
      }
    });
  }

  /** Ask the server to cancel the statement this connection is running; it then rejects with the code
   * 57014. Resolves once the server has taken the request. With no statement running it does nothing. */
  cancel() {
    if (!this.backendKey) return Promise.resolve();
    const { pid, secret } = this.backendKey;
    return new Promise((resolve, reject) => {
      // The request travels on a connection of its own, which the server closes without an answer.
      const socket = openSocket(this._options, () => socket.write(encode.cancel(pid, secret)));
      socket.setTimeout(CANCEL_GRACE_MS, () => socket.destroy());
      socket.once('error', reject);
      socket.once('close', () => resolve());
      socket.resume();
    });
  }

  /** Take the frames that are not part of a statement's answer. */
  _intercept(msg) {
    if (msg.type === B.NOTIFICATION) {
      const note = decodeNotification(new Reader(msg.payload));
      const poll = this._polls.shift();
      if (poll) poll.resolve(note);
      else if (this.listenerCount('notification')) this._emitLater('notification', note);
      else this._notifications.push(note);
      return true;
    }
    if (msg.type === B.NOTICE) {
      const r = new Reader(msg.payload);
      const notice = { severity: r.str(), code: r.str(), message: r.str() };
      if (this._options.onNotice) process.nextTick(this._options.onNotice, notice);
      this._emitLater('notice', notice);
      return true;
    }
    if (msg.type === B.ERROR && this._ready && this._active === 0) {
      // No statement is running, so this is the server's reason for ending the session.
      const r = new Reader(msg.payload);
      this._reader._fail(new NusaError(r.str(), r.str()));
      return true;
    }
    return false;
  }

  _failPolls(err) {
    const polls = this._polls;
    this._polls = [];
    for (const poll of polls) poll.reject(err);
  }

  /** Whether the connection can still run statements. */
  get isOpen() {
    return this._reader.error === null && !this._socket.destroyed;
  }

  /** Note the transaction state a ReadyForQuery carries. */
  _onReady(msg) {
    if (msg.payload.length) this._txStatus = String.fromCharCode(msg.payload[0]);
    if (this._txStatus !== 'I') this._reportsTxn = true;
    // A server that never reports a transaction leaves the flag to BEGIN, commit() and rollback().
    if (this._reportsTxn) this._inTxn = this._txStatus !== 'I';
  }

  /** Whether a pool has to call _reset() before handing the connection to someone else. */
  get _needsReset() {
    return this._active > 0 || this._inTxn || this._settingsChanged || this._listening
      || this._notifications.length > 0;
  }

  /** Undo what the last user left: an open transaction, SET values, subscriptions. */
  _reset() {
    return this._exclusive(async () => {
      if (this._inTxn) {
        await this._runControl('ROLLBACK');
        this._inTxn = false;
      }
      if (this._settingsChanged) {
        await this._runControl('RESET ROLE');
        await this._runControl('RESET ALL');
        this._settingsChanged = false;
      }
      if (this._listening) {
        await this._runControl('UNLISTEN *');
        this._listening = false;
      }
      this._notifications = [];
    });
  }

  /** Send a transaction-control statement (BEGIN/COMMIT/ROLLBACK) and drain to ReadyForQuery. */
  async _runControl(sql) {
    this._send(encode.query(sql));
    return this._collect();
  }

  /** Open a transaction before the first statement when not in autocommit mode. */
  async _beginIfNeeded() {
    if (!this._options.autocommit && !this._inTxn) {
      await this._runControl('BEGIN');
      this._inTxn = true;
    }
  }

  /** Commit the current transaction. A no-op in autocommit mode or with no open transaction. Rejects
   * when a statement of the transaction had failed: the server then rolls it back. */
  commit() {
    return this._options.autocommit ? Promise.resolve() : this._endTransaction('COMMIT');
  }

  /** Roll back the current transaction, discarding its uncommitted changes. A no-op in autocommit
   * mode or with no open transaction. */
  rollback() {
    return this._options.autocommit ? Promise.resolve() : this._endTransaction('ROLLBACK');
  }

  /**
   * Run `work(connection)` in a transaction: COMMIT when it resolves, ROLLBACK when it rejects.
   * `options`: `isolation` (such as 'serializable') and `readOnly`. Every statement the connection
   * runs meanwhile belongs to the transaction; give concurrent work its own connection from a pool.
   */
  async transaction(work, options) {
    const sql = beginSql(options);
    await this._exclusive(async () => {
      if (this._inTxn) throw new Error('nusadb: a transaction is already open on this connection');
      await this._runControl(sql);
      this._inTxn = true;
    });
    let result;
    try {
      result = await work(this);
    } catch (err) {
      await this._endTransaction('ROLLBACK').catch(() => {});
      throw err;
    }
    await this._endTransaction('COMMIT');
    return result;
  }

  _endTransaction(sql) {
    return this._exclusive(async () => {
      if (!this._inTxn) return;
      const { tag } = await this._runControl(sql);
      this._inTxn = false;
      if (sql === 'COMMIT' && tag === 'ROLLBACK') {
        throw new NusaError('25P02', 'a statement of the transaction failed, so COMMIT rolled it back');
      }
    });
  }

  /** Establish a savepoint inside the open transaction (SAVEPOINT name) — a named marker you can
   * later roll back to without ending the transaction. Requires autocommit off; a BEGIN is opened
   * lazily if none is active yet. */
  async savepoint(name) {
    if (this._options.autocommit) {
      throw new Error('nusadb: cannot set a savepoint in autocommit mode');
    }
    const sql = `SAVEPOINT ${quoteIdentifier(name)}`;
    await this._exclusive(async () => {
      await this._beginIfNeeded();
      await this._runControl(sql);
    });
  }

  /** Roll back to a savepoint (ROLLBACK TO SAVEPOINT name); the transaction stays open. */
  async rollbackToSavepoint(name) {
    const sql = `ROLLBACK TO SAVEPOINT ${quoteIdentifier(name)}`;
    await this._exclusive(async () => {
      if (this._options.autocommit || !this._inTxn) {
        throw new Error('nusadb: no active transaction to roll back to a savepoint');
      }
      await this._runControl(sql);
    });
  }

  /** Release (forget) a savepoint (RELEASE SAVEPOINT name), keeping its work. */
  async releaseSavepoint(name) {
    const sql = `RELEASE SAVEPOINT ${quoteIdentifier(name)}`;
    await this._exclusive(async () => {
      if (this._options.autocommit || !this._inTxn) {
        throw new Error('nusadb: no active transaction to release a savepoint');
      }
      await this._runControl(sql);
    });
  }

  /** Subscribe to asynchronous notifications on `channel` (LISTEN channel). Collect them with
   * notifications() or poll(). */
  async listen(channel) {
    const sql = `LISTEN ${quoteIdentifier(channel)}`;
    await this._exclusive(() => this._runControl(sql));
  }

  /** Stop listening on `channel` (UNLISTEN channel), or on every channel when `channel` is omitted
   * (UNLISTEN *). */
  async unlisten(channel) {
    const target = channel === undefined || channel === null ? '*' : quoteIdentifier(channel);
    await this._exclusive(() => this._runControl(`UNLISTEN ${target}`));
  }

  /** Send a notification on `channel` with an optional `payload` (NOTIFY channel[, 'payload']). */
  async notify(channel, payload) {
    let sql = `NOTIFY ${quoteIdentifier(channel)}`;
    if (payload !== undefined && payload !== null) sql += `, ${quoteLiteral(payload)}`;
    await this._exclusive(() => this._runControl(sql));
  }

  /** Return and clear the notifications already received (buffered while reading other responses).
   * Does not touch the socket — use poll() to wait for new ones. */
  notifications() {
    const pending = this._notifications;
    this._notifications = [];
    return pending;
  }

  /** Wait up to `timeoutMs` for the next notification (a buffered one is returned immediately; `null`
   * on timeout). `timeoutMs` of `null` blocks until one arrives; `0` polls without blocking. Only
   * meaningful after listen(). */
  async poll(timeoutMs = 0) {
    if (this._notifications.length) return this._notifications.shift();
    if (this._reader.error) throw this._reader.error;
    return new Promise((resolve, reject) => {
      let timer = null;
      const poll = {
        resolve: (note) => {
          clearTimeout(timer);
          resolve(note);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      };
      this._polls.push(poll);
      if (timeoutMs !== null && timeoutMs !== undefined) {
        timer = setTimeout(() => {
          this._polls.splice(this._polls.indexOf(poll), 1);
          resolve(null);
        }, timeoutMs);
      }
    });
  }

  async _read() {
    return this._reader.read();
  }

  async _handshake() {
    this._send(encode.startup(this._options.user, this._options.database));
    for (;;) {
      const msg = await this._read();
      if (msg.type === B.READY) {
        this._ready = true;
        return;
      }
      if (msg.type === B.ERROR) {
        const r = new Reader(msg.payload);
        throw new NusaError(r.str(), r.str());
      }
      if (msg.type === B.AUTH) {
        const r = new Reader(msg.payload);
        const sub = r.u32();
        if (sub === AUTH.SASL) {
          const count = r.u16();
          const mechs = [];
          for (let i = 0; i < count; i += 1) mechs.push(r.str());
          await this._scram(mechs);
        }
      } else if (msg.type === B.BACKEND_KEY) {
        const r = new Reader(msg.payload);
        this.backendKey = { pid: r.u32(), secret: r.u32() };
      }
    }
  }

  async _scram(mechs) {
    if (!mechs.includes(SCRAM_MECHANISM)) {
      throw new Error('nusadb: server offered no supported SASL mechanism');
    }
    if (this._options.password === null || this._options.password === undefined) {
      throw new Error('nusadb: server requires a password but none was given');
    }
    const { bare, full } = scram.clientFirst(this._options.user);
    this._send(encode.saslInitial(SCRAM_MECHANISM, Buffer.from(full, 'utf8')));

    let msg = await this._read();
    if (msg.type === B.ERROR) {
      const r = new Reader(msg.payload);
      throw new NusaError(r.str(), r.str());
    }
    let r = new Reader(msg.payload);
    if (msg.type !== B.AUTH || r.u32() !== AUTH.SASL_CONTINUE) {
      throw new Error('nusadb: expected a SASL continue message');
    }
    const serverFirst = r.rest().toString('utf8');

    const { final, expected } = scram.clientFinal(this._options.password, bare, serverFirst);
    this._send(encode.saslResponse(final));

    msg = await this._read();
    if (msg.type === B.ERROR) {
      const er = new Reader(msg.payload);
      throw new NusaError(er.str(), er.str());
    }
    r = new Reader(msg.payload);
    if (msg.type !== B.AUTH || r.u32() !== AUTH.SASL_FINAL) {
      throw new Error('nusadb: expected a SASL final message');
    }
    if (!scram.verifyServerFinal(r.rest().toString('utf8'), expected)) {
      throw new Error('nusadb: server signature did not verify');
    }
  }

  /** Read one answer up to ReadyForQuery. `results` holds one entry per statement that completed;
   * `parameterTypes` the type tags of a described statement's parameters. */
  async _collect() {
    const results = [];
    let parameterTypes = [];
    let current = emptyResult();
    let error = null;
    for (;;) {
      const msg = await this._read();
      const r = new Reader(msg.payload);
      switch (msg.type) {
        case B.ROW_DESCRIPTION:
        case B.ROW_DESCRIPTION_TYPED:
        case B.ROW_DESCRIPTION_META: {
          current = emptyResult();
          current.fields = readFields(msg.type, r);
          break;
        }
        case B.PARAMETER_DESCRIPTION: {
          const n = r.u16();
          // Before protocol 1.4 the count comes alone.
          parameterTypes = [...r.rest()].slice(0, n);
          break;
        }
        case B.DATA_ROW:
          current.rows.push(r.fields());
          break;
        case B.COMMAND_COMPLETE:
          current.tag = r.str();
          if (current.tag === 'SET') this._settingsChanged = true;
          else if (current.tag === 'LISTEN') this._listening = true;
          results.push(current);
          current = emptyResult();
          break;
        case B.COPY_IN:
          // The server waits for data this call does not have: end the COPY, or both sides wait.
          this._send(encode.copyFail('the statement was not sent through copyIn()'));
          error = new Error('nusadb: use copyIn() for COPY ... FROM STDIN');
          break;
        case B.COPY_OUT:
          error = new Error('nusadb: use copyOut() for COPY ... TO STDOUT');
          break;
        case B.ERROR:
          error = error || new NusaError(r.str(), r.str());
          break;
        case B.READY:
          this._onReady(msg);
          if (error) throw error;
          return { ...(results[results.length - 1] || current), results, parameterTypes };
        default:
          break;
      }
    }
  }

  /** The type tags of the parameters of `sql`, or an empty list when the server cannot tell. */
  async _parameterTypes(sql) {
    this._send(encode.parse('', sql));
    this._send(encode.describeStatement(''));
    this._send(encode.sync());
    try {
      return (await this._collect()).parameterTypes;
    } catch (err) {
      // Running the statement reports the same error, where the caller expects it.
      if (err instanceof NusaError) return [];
      throw err;
    }
  }

  _freshName(prefix) {
    this._counter += 1;
    return `nusa_${prefix}_${this._counter}`;
  }

  /**
   * Run one SQL string. Returns { columns, columnTypes, fields, rows, rowCount, command }. For several
   * statements separated by `;` that is the last one's result, and `results` holds every one's.
   * `options`: `rowMode` ('array' or 'object'), `timeout` (milliseconds) and `signal` (AbortSignal).
   */
  async query(sql, params, options = {}) {
    const rowMode = this._rowMode(options);
    return this._limited(options, async () => {
      await this._beginIfNeeded();
      if (params && params.length) {
        this._send(await this._parseAndBind(sql, params));
        this._send(encode.execute('', 0));
        this._send(encode.sync());
      } else {
        this._send(encode.query(sql));
      }
      return shape(await this._collect(), rowMode);
    });
  }

  _rowMode({ rowMode = this._options.rowMode }) {
    checkRowMode(rowMode);
    return rowMode;
  }

  /** The frames that parse `sql`, bind `params` and describe the result, in the unnamed portal. */
  async _parseAndBind(sql, params) {
    const types = params.some(needsType) ? await this._parameterTypes(sql) : [];
    return Buffer.concat([
      encode.parse('', sql, declaredTypes(types)),
      encode.bind('', '', params.map((value, i) => encodeParam(value, types[i]))),
      encode.describePortal(''),
    ]);
  }

  /**
   * Run one row-returning statement and iterate over its rows, fetching `batchSize` at a time, so a
   * large result never sits in memory whole: `for await (const row of conn.stream(sql, params))`.
   * The connection runs nothing else until the loop ends; leaving the loop early ends it as well.
   */
  async* stream(sql, params = [], options = {}) {
    const { batchSize = 1000 } = options;
    if (!Number.isInteger(batchSize) || batchSize < 1) {
      throw new RangeError('nusadb: batchSize must be a positive integer');
    }
    const rowMode = this._rowMode(options);
    let finish;
    const finished = new Promise((resolve) => {
      finish = resolve;
    });
    await new Promise((resolve, reject) => {
      this._exclusive(() => {
        this._streaming = true;
        resolve();
        return finished;
      }).catch(reject);
    });
    let started = false;
    try {
      await this._beginIfNeeded();
      const head = await this._parseAndBind(sql, params || []);
      started = true;
      this._send(head);
      let fields = [];
      for (let more = true; more;) {
        this._send(encode.execute('', batchSize));
        const rows = [];
        for (let reading = true; reading;) {
          const msg = await this._read();
          const r = new Reader(msg.payload);
          switch (msg.type) {
            case B.ROW_DESCRIPTION:
            case B.ROW_DESCRIPTION_TYPED:
            case B.ROW_DESCRIPTION_META:
              fields = readFields(msg.type, r);
              break;
            case B.DATA_ROW:
              rows.push(r.fields());
              break;
            case B.PORTAL_SUSPENDED:
              reading = false;
              break;
            case B.COMMAND_COMPLETE:
              reading = false;
              more = false;
              break;
            case B.ERROR:
              throw new NusaError(r.str(), r.str());
            default:
              break;
          }
        }
        for (const row of rows) yield shapeRow(row, fields, rowMode);
      }
    } finally {
      try {
        if (started && this.isOpen) {
          this._send(encode.sync());
          await this._drainToReady();
        }
      } finally {
        this._streaming = false;
        finish();
      }
    }
  }

  /** Prepare a named statement; returns a handle with .execute(params, options) and .close(). */
  async prepare(sql) {
    const { name, types } = await this._exclusive(() => this._prepare(sql));
    let open = true;
    return {
      name,
      execute: async (params, options = {}) => {
        if (!open) throw new Error('nusadb: the prepared statement is closed');
        const rowMode = this._rowMode(options);
        return this._limited(options, async () => {
          await this._beginIfNeeded();
          const encoded = (params || []).map((value, i) => encodeParam(value, types[i]));
          this._send(encode.bind('', name, encoded));
          this._send(encode.describePortal(''));
          this._send(encode.execute('', 0));
          this._send(encode.sync());
          return shape(await this._collect(), rowMode);
        });
      },
      close: async () => {
        if (!open) return;
        open = false;
        await this._exclusive(() => this._closeStatement(name));
      },
    };
  }

  async _closeStatement(name) {
    this._send(encode.closeStatement(name));
    this._send(encode.sync());
    await this._collect();
  }

  async _prepare(sql) {
    const name = this._freshName('stmt');
    this._send(encode.parse(name, sql));
    this._send(encode.describeStatement(name));
    this._send(encode.sync());
    const { parameterTypes: types } = await this._collect(); // surfaces a parse error
    const declared = declaredTypes(types);
    if (!declared.length) return { name, types };
    // Parse takes the types, so the statement is prepared again now that they are known.
    const typedName = this._freshName('stmt');
    this._send(encode.parse(typedName, sql, declared));
    this._send(encode.closeStatement(name));
    this._send(encode.sync());
    await this._collect();
    return { name: typedName, types };
  }

  /**
   * Run one statement once per parameter set, reusing a single prepared statement: the bulk
   * insert/update path. Returns `{ rowCount, counts }`: `counts[i]` is the affected-row count of the
   * i-th set, `rowCount` their sum. The sets are sent in batches, without waiting for each answer. The
   * first failing set rejects and the sets after it do not run. In autocommit mode outside a
   * transaction the call is one transaction: when it rejects, none of its sets is applied, and when it
   * loses a write conflict or deadlock it runs again from the first set (see BATCH_RETRIES). Inside a
   * transaction it is part of that transaction, which a failing set fails, as any failed statement does.
   */
  async executeMany(sql, paramSets) {
    return this._exclusive(async () => {
      const sets = [...(paramSets || [])];
      const { name, types } = await this._prepare(sql);
      try {
        await this._beginIfNeeded();
        // A transaction of its own makes the call all or nothing on every server version (from
        // 0.1.0-beta.25 on, the server takes back only the failing batch). It is opened and committed
        // by statements sent with the first and the last batch, so it costs no round trip. A failing
        // set makes the server skip the rest of its batch, the COMMIT included.
        const own = this._options.autocommit && !this._inTxn && sets.length > 1;
        for (let retries = 0; ; retries += 1) {
          try {
            const counts = await this._runBatch(name, types, sets, own);
            return { rowCount: counts.reduce((sum, n) => sum + n, 0), counts };
          } catch (err) {
            // A failed call leaves its own transaction open (failed, or before a value that could not
            // be sent): take it back.
            if (own && this.isOpen && this._txStatus !== 'I') await this._runControl('ROLLBACK').catch(() => {});
            // Run it again only when that transaction is known to be gone and the connection is fine.
            const again = own && retries < BATCH_RETRIES && err instanceof NusaError && RETRYABLE.has(err.code)
              && this.isOpen && this._txStatus === 'I';
            if (!again) throw err;
          }
          await retryPause(retries + 1);
        }
      } finally {
        if (this.isOpen) await this._closeStatement(name);
      }
    });
  }

  /** One attempt of an executeMany: every set, in batches, inside BEGIN and COMMIT when `own`. Resolves
   * to the count of each set. */
  async _runBatch(name, types, sets, own) {
    const counts = [];
    for (let from = 0; from < sets.length; from += BATCH_SETS) {
      const first = own && from === 0;
      const last = own && from + BATCH_SETS >= sets.length;
      const frames = first ? [BEGIN_FRAMES] : [];
      for (const params of sets.slice(from, from + BATCH_SETS)) {
        const encoded = (params || []).map((value, i) => encodeParam(value, types[i]));
        frames.push(encode.bind('', name, encoded), encode.execute('', 0));
      }
      if (last) frames.push(COMMIT_FRAMES);
      frames.push(encode.sync());
      this._send(Buffer.concat(frames));
      const { results } = await this._collect();
      const mine = results.slice(first ? 1 : 0, last ? results.length - 1 : results.length);
      for (const result of mine) counts.push(affected(result.tag) || 0);
    }
    return counts;
  }

  /**
   * Bulk-load via `COPY ... FROM STDIN` (§12.1). `data` is in the server's text format (tab-delimited
   * fields, `\N` for SQL NULL, one row per line): a Buffer or string, or for a large load a readable
   * stream or any (async) iterable of them, read as fast as the server takes it. Resolves to the
   * number of rows loaded. A refused COPY (bad SQL, an RLS-protected table) rejects; the connection
   * stays usable.
   */
  async copyIn(sql, data) {
    const source = data !== null && typeof data === 'object' && !ArrayBuffer.isView(data)
      && (data[Symbol.asyncIterator] || data[Symbol.iterator])
      ? data
      : [ArrayBuffer.isView(data) ? data : String(data)];
    return this._exclusive(() => this._copyIn(sql, source));
  }

  async _copyIn(sql, source) {
    await this._beginIfNeeded();
    this._send(encode.query(sql));
    await this._awaitCopyStart(B.COPY_IN);
    try {
      for await (const piece of source) {
        const buf = ArrayBuffer.isView(piece)
          ? Buffer.from(piece.buffer, piece.byteOffset, piece.byteLength)
          : Buffer.from(String(piece), 'utf8');
        for (let off = 0; off < buf.length; off += COPY_CHUNK) {
          await this._sendAndDrain(encode.copyData(buf.subarray(off, off + COPY_CHUNK)));
        }
        // The server only speaks up during the load to refuse it: the rest would be read for nothing.
        if (this._reader.hasFrame) break;
      }
    } catch (err) {
      if (this.isOpen) {
        this._send(encode.copyFail('the client could not read its data'));
        await this._drainToReady();
      }
      throw err;
    }
    this._send(encode.copyDone());
    return this._finishCopy();
  }

  /** Send a frame and, when the socket is full, wait until it takes more. */
  async _sendAndDrain(data) {
    if (this._reader.error) throw this._reader.error;
    if (this._socket.write(data)) return;
    await new Promise((resolve) => {
      const done = () => {
        this._socket.removeListener('drain', done);
        this._socket.removeListener('close', done);
        resolve();
      };
      this._socket.once('drain', done);
      this._socket.once('close', done);
    });
  }

  /**
   * Bulk-export via `COPY ... TO STDOUT` (§12.2), in the server's text format (tab-delimited, `\N` for
   * NULL). Resolves to `{ rowCount, data }`, `data` being a Buffer. Given a `destination`, a writable
   * stream, the rows are written to it as they arrive and `data` is null; it is not ended.
   */
  async copyOut(sql, destination) {
    return this._exclusive(() => this._copyOut(sql, destination));
  }

  async _copyOut(sql, destination) {
    await this._beginIfNeeded();
    this._send(encode.query(sql));
    await this._awaitCopyStart(B.COPY_OUT);
    const chunks = [];
    const write = (chunk) => new Promise((resolve, reject) => {
      destination.write(chunk, (err) => (err ? reject(err) : resolve()));
    });
    // A failed write also raises 'error'; it is reported through the rejection.
    const ignore = () => {};
    if (destination) destination.on('error', ignore);
    let failure = null;
    for (;;) {
      const msg = await this._read();
      if (msg.type === B.COPY_DATA) {
        if (!destination) chunks.push(msg.payload);
        else if (!failure) await write(msg.payload).catch((err) => { failure = { err }; });
      } else if (msg.type === B.COPY_DONE) {
        break;
      } else if (msg.type === B.ERROR) {
        const r = new Reader(msg.payload);
        const err = new NusaError(r.str(), r.str());
        await this._drainToReady();
        throw err;
      }
    }
    const rowCount = await this._finishCopy();
    if (failure) throw failure.err;
    if (destination) destination.removeListener('error', ignore);
    return { rowCount, data: destination ? null : Buffer.concat(chunks) };
  }

  /** Read until the expected CopyInResponse/CopyOutResponse; a refused COPY arrives as Error then
   * ReadyForQuery and is thrown, the connection left ready. */
  async _awaitCopyStart(expected) {
    let error = null;
    for (;;) {
      const msg = await this._read();
      if (msg.type === expected) return;
      if (msg.type === B.ERROR) {
        const r = new Reader(msg.payload);
        error = new NusaError(r.str(), r.str());
      } else if (msg.type === B.READY) {
        this._onReady(msg);
        throw error || new Error('nusadb: COPY did not start');
      }
    }
  }

  /** Drain to ReadyForQuery, returning the row count from the `COPY <n>` command tag. */
  async _finishCopy() {
    let tag = null;
    let error = null;
    for (;;) {
      const msg = await this._read();
      if (msg.type === B.COMMAND_COMPLETE) {
        tag = new Reader(msg.payload).str();
      } else if (msg.type === B.ERROR) {
        const r = new Reader(msg.payload);
        error = new NusaError(r.str(), r.str());
      } else if (msg.type === B.READY) {
        this._onReady(msg);
        if (error) throw error;
        return affected(tag) || 0;
      }
    }
  }

  /** Best-effort resync: read and discard frames until ReadyForQuery. */
  async _drainToReady() {
    for (;;) {
      const msg = await this._read();
      if (msg.type === B.READY) {
        this._onReady(msg);
        return;
      }
    }
  }

  /** Close the connection (Terminate). */
  async close() {
    try {
      this._send(encode.terminate());
    } catch (_e) {
      // ignore
    }
    this._socket.destroy();
  }
}

function checkRowMode(rowMode) {
  if (rowMode !== undefined && rowMode !== 'array' && rowMode !== 'object') {
    throw new TypeError("nusadb: rowMode must be 'array' or 'object'");
  }
}

function emptyResult() {
  return { fields: [], rows: [], tag: null };
}

function affected(tag) {
  if (!tag) return null;
  const last = tag.split(' ').pop();
  const n = Number.parseInt(last, 10);
  return Number.isNaN(n) ? null : n;
}

function shape(raw, rowMode) {
  const result = shapeOne(raw, rowMode);
  if (raw.results.length > 1) result.results = raw.results.map((one) => shapeOne(one, rowMode));
  return result;
}

/** Decode a row's cells by their columns' types. */
function shapeRow(cells, fields, rowMode) {
  if (rowMode !== 'object') return cells.map((cell, i) => decodeCell(cell, fields[i]));
  return Object.fromEntries(fields.map((field, i) => [field.name, decodeCell(cells[i], field)]));
}

function shapeOne({ fields, rows, tag }, rowMode) {
  return {
    columns: fields.map((field) => field.name),
    // Per-column type names; `null` when the server answered with the untyped (1.0) RowDescription.
    columnTypes: fields.map((field) => field.type),
    fields,
    rows: rows.map((cells) => shapeRow(cells, fields, rowMode)),
    rowCount: fields.length ? rows.length : affected(tag),
    command: tag,
  };
}

module.exports = { Connection, NusaError };
