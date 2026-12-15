'use strict';

const { Connection } = require('./connection');
const { readOptions } = require('./url');

/** A bounded async connection pool. */
class Pool {
  constructor(options = {}) {
    const { maxSize = 10, ...connOptions } = readOptions(options);
    this._max = Math.max(1, maxSize);
    this._options = connOptions;
    this._idle = [];
    // Connections handed out by acquire() and not yet released.
    this._used = new Set();
    this._live = 0;
    this._waiters = [];
    this._closed = false;
  }

  get idleCount() {
    return this._idle.length;
  }

  async acquire() {
    if (this._closed) throw new Error('nusadb: pool is closed');
    while (this._idle.length) {
      const conn = this._idle.pop();
      if (conn.isOpen) {
        this._used.add(conn);
        return conn;
      }
      this._live -= 1;
    }
    if (this._live < this._max) return this._open();
    return new Promise((resolve, reject) => this._waiters.push({ resolve, reject }));
  }

  async _open() {
    this._live += 1;
    let conn;
    try {
      conn = await Connection.connect(this._options);
    } catch (err) {
      this._live -= 1;
      this._serveWaiter();
      throw err;
    }
    if (this._closed) {
      this._live -= 1;
      await conn.close();
      throw new Error('nusadb: pool is closed');
    }
    this._used.add(conn);
    return conn;
  }

  /** Open a connection for the longest waiter when a slot is free. */
  _serveWaiter() {
    if (this._closed || this._live >= this._max) return;
    const waiter = this._waiters.shift();
    if (waiter) this._open().then(waiter.resolve, waiter.reject);
  }

  /**
   * Give a connection back. An open transaction is rolled back and the session's SET values and
   * LISTEN subscriptions are cleared before anyone else gets it; a connection that is closed, or
   * cannot be cleared, leaves the pool. Releasing a connection twice has no effect.
   */
  release(conn) {
    if (!this._used.delete(conn)) return;
    conn.removeAllListeners();
    if (conn.isOpen && !this._closed && conn._needsReset) {
      conn._reset().then(() => this._put(conn), () => this._drop(conn));
    } else {
      this._put(conn);
    }
  }

  _put(conn) {
    if (this._closed || !conn.isOpen) {
      this._drop(conn);
      return;
    }
    const waiter = this._waiters.shift();
    if (waiter) {
      this._used.add(conn);
      waiter.resolve(conn);
    } else {
      this._idle.push(conn);
    }
  }

  _drop(conn) {
    this._live -= 1;
    conn.close();
    this._serveWaiter();
  }

  /** Acquire a connection, run `fn`, and always release it. */
  async withConnection(fn) {
    const conn = await this.acquire();
    try {
      return await fn(conn);
    } finally {
      this.release(conn);
    }
  }

  /** Run one statement on a connection of the pool; the arguments are Connection.query()'s. */
  query(sql, params, options) {
    return this.withConnection((conn) => conn.query(sql, params, options));
  }

  /** Run `work(connection)` in a transaction on a connection of its own; see Connection.transaction(). */
  transaction(work, options) {
    return this.withConnection((conn) => conn.transaction(work, options));
  }

  /** Close the idle connections and refuse new work. A connection still in use is closed when it is
   * released. */
  async close() {
    this._closed = true;
    const waiters = this._waiters;
    this._waiters = [];
    for (const waiter of waiters) waiter.reject(new Error('nusadb: pool is closed'));
    const idle = this._idle;
    this._idle = [];
    this._live -= idle.length;
    await Promise.all(idle.map((c) => c.close()));
  }
}

module.exports = { Pool };
