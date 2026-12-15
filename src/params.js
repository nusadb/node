'use strict';

const { ARRAY_OF } = require('./protocol');

// Rendering of parameter values in the wire text format.
//
// The server infers the type of an undeclared parameter from its text: an integer, then a float,
// then a boolean, else text. That reads the string '00123' meant for a TEXT column as a number, and
// rounds a long decimal meant for a NUMERIC one. A statement with such a value is described first,
// so that its parameters can be declared; every other statement is sent as it is.

const TAG = { NUMERIC: 0x04, TEXT: 0x05, DATE: 0x07, TIMESTAMP: 0x0a, JSON: 0x0e };

// The types to declare when the server reports them. The others take the value by inference.
const DECLARED = new Set([TAG.TEXT, TAG.NUMERIC, TAG.JSON]);

const NUMBER_LIKE = /^\s*[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?\s*$/i;
const WORD_LIKE = /^\s*([+-]?(inf|infinity|nan)|t|f|true|false)\s*$/i;

const INT64_MIN = -(BigInt(2) ** BigInt(63));
const INT64_MAX = BigInt(2) ** BigInt(63) - BigInt(1);

/** Whether the server would read `text` as something other than text. */
function looksTyped(text) {
  return NUMBER_LIKE.test(text) || WORD_LIKE.test(text);
}

/** Whether `value` can only be rendered or declared rightly knowing the parameter's type. */
function needsType(value) {
  switch (typeof value) {
    case 'string':
      return looksTyped(value);
    case 'bigint':
      return value < INT64_MIN || value > INT64_MAX;
    case 'object':
      if (value === null || Buffer.isBuffer(value) || ArrayBuffer.isView(value)) return false;
      if (value instanceof Date || Array.isArray(value)) return true;
      return looksTyped(objectText(value));
    default:
      return false;
  }
}

/** The type tags to declare in Parse, given the ones the server reported for the statement. */
function declaredTypes(types) {
  return types.some((tag) => DECLARED.has(tag)) ? types.map((tag) => (DECLARED.has(tag) ? tag : 0)) : [];
}

/** An object that has its own text form (a decimal, a date library's value) keeps it; any other
 * object is JSON. */
function objectText(value) {
  return typeof value.toString !== 'function' || value.toString === Object.prototype.toString
    ? JSON.stringify(value)
    : String(value);
}

function pad(n, width = 2) {
  return String(n).padStart(width, '0');
}

/** A TIMESTAMP has no zone and is read back as local time, so it is written as local time. A DATE is
 * read back as midnight UTC: a value that is exactly that keeps its day, any other is its local day.
 * Everywhere else a Date is an instant. */
function dateText(value, tag) {
  if (Number.isNaN(value.getTime())) throw new TypeError('nusadb: cannot bind an invalid Date');
  const local = `${pad(value.getFullYear(), 4)}-${pad(value.getMonth() + 1)}-${pad(value.getDate())}`;
  if (tag === TAG.DATE) {
    return value.getTime() % 86400000 === 0 ? value.toISOString().slice(0, 10) : local;
  }
  if (tag === TAG.TIMESTAMP) {
    return `${local} ${pad(value.getHours())}:${pad(value.getMinutes())}:${pad(value.getSeconds())}`
      + `.${pad(value.getMilliseconds(), 3)}`;
  }
  return value.toISOString();
}

function arrayText(items, elementTag) {
  const parts = items.map((item) => {
    if (item === null || item === undefined) return 'NULL';
    if (Array.isArray(item)) return arrayText(item, elementTag);
    const text = paramText(item, elementTag);
    if (typeof item === 'number' || typeof item === 'bigint' || typeof item === 'boolean') return text;
    return `"${text.replace(/(["\\])/g, '\\$1')}"`;
  });
  return `{${parts.join(',')}}`;
}

function paramText(value, tag) {
  if (typeof value !== 'object') return String(value);
  // Bytes bind as the BYTEA text form `\x<hex>`, which the server coerces into a BYTEA column.
  if (Buffer.isBuffer(value)) return `\\x${value.toString('hex')}`;
  if (ArrayBuffer.isView(value)) {
    return paramText(Buffer.from(value.buffer, value.byteOffset, value.byteLength));
  }
  if (value instanceof Date) return dateText(value, tag);
  if (Array.isArray(value)) {
    return tag === TAG.JSON ? JSON.stringify(value) : arrayText(value, tag & ARRAY_OF ? tag & 0x7f : 0);
  }
  return objectText(value);
}

/** One parameter as a Bind field: a Buffer, or null for SQL NULL. `tag` is the parameter's type tag
 * where the server reported one, else 0. */
function encodeParam(value, tag = 0) {
  if (value === null || value === undefined) return null;
  return Buffer.from(paramText(value, tag), 'utf8');
}

module.exports = { encodeParam, needsType, declaredTypes };
