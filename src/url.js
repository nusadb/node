'use strict';

const FLAGS = { true: true, false: false };

function flag(name, value) {
  if (!(value in FLAGS)) throw new TypeError(`nusadb: ${name} in the URL must be true or false`);
  return FLAGS[value];
}

function count(name, value) {
  if (!/^\d+$/.test(value)) throw new TypeError(`nusadb: ${name} in the URL must be a number`);
  return Number(value);
}

const PARAMS = {
  tls(value) {
    if (value === 'skip-verify') return { rejectUnauthorized: false };
    return flag('tls', value) ? {} : null;
  },
  autocommit: (value) => flag('autocommit', value),
  connectTimeout: (value) => count('connectTimeout', value),
  queryTimeout: (value) => count('queryTimeout', value),
  rowMode: (value) => value,
};

/** The connection options in `nusadb://user:password@host:port/database?param=value`. A parameter it
 * does not know is an error, so that a misspelt one is not lost. */
function parseUrl(text) {
  let url;
  try {
    url = new URL(text);
  } catch {
    // The URL may hold a password, so it stays out of the message.
    throw new TypeError('nusadb: invalid connection URL');
  }
  if (url.protocol !== 'nusadb:') throw new TypeError('nusadb: the connection URL must start with nusadb://');
  const options = {};
  if (url.hostname) options.host = decodeURIComponent(url.hostname).replace(/^\[|\]$/g, '');
  if (url.port) options.port = Number(url.port);
  if (url.username) options.user = decodeURIComponent(url.username);
  if (url.password) options.password = decodeURIComponent(url.password);
  if (url.pathname.length > 1) options.database = decodeURIComponent(url.pathname.slice(1));
  for (const [name, value] of url.searchParams) {
    if (!Object.prototype.hasOwnProperty.call(PARAMS, name)) {
      throw new TypeError(`nusadb: unknown parameter "${name}" in the connection URL`);
    }
    options[name] = PARAMS[name](value);
  }
  return options;
}

/** Options given as a URL, as an object, or as an object with a `url` whose other fields win. */
function readOptions(given) {
  if (typeof given === 'string') return parseUrl(given);
  const { url, ...rest } = given || {};
  if (url === undefined) return rest;
  const set = Object.entries(rest).filter(([, value]) => value !== undefined);
  return { ...parseUrl(url), ...Object.fromEntries(set) };
}

module.exports = { readOptions };
