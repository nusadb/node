'use strict';

const { Connection, NusaError } = require('./connection');
const { Pool } = require('./pool');

/**
 * Open a connection to a NusaDB server.
 * @param {string|object} options a nusadb:// URL, or an object: url, host, port, user, database, password, tls, ...
 * @returns {Promise<Connection>}
 */
function connect(options) {
  return Connection.connect(options);
}

module.exports = { connect, Connection, Pool, NusaError };
