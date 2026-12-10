'use strict';

const { encrypt, decrypt, redactValue } = require('./codec');
const { isNodeId } = require('./keys');

const MAX_ENTRIES = 1000;
const MAX_BYTES = 1024 * 1024;
const MAX_ENTRY_BYTES = 8192;
const MAX_WIRE_BYTES = 4 * Math.ceil((MAX_BYTES + MAX_ENTRIES + 30) / 3) + 256;

class LogCache {
  constructor() {
    this.entries = [];
    this.bytes = 0;
    this.version = 0;
  }

  add(event) {
    if (!isNodeId(event?.id) || (event.level !== 20 && event.level !== 30)) return;
    const descriptor = Object.getOwnPropertyDescriptor(event, 'msg');
    let text = '[non-text log omitted]';
    if (descriptor && Object.hasOwn(descriptor, 'value')) {
      if (typeof descriptor.value === 'string') text = descriptor.value;
      else if (descriptor.value instanceof Error) {
        const message = Object.getOwnPropertyDescriptor(descriptor.value, 'message');
        if (message && typeof message.value === 'string') text = message.value;
      }
    }
    if (Buffer.byteLength(text) > MAX_ENTRY_BYTES) throw new RangeError('node log entry limit exceeded');
    const entry = {
      id: event.id,
      level: event.level === 20 ? 'error' : 'warn',
      timestamp: Number.isSafeInteger(event.timestamp) && event.timestamp >= 0 ? event.timestamp : Date.now(),
      text: redactValue(text)
    };
    const size = Buffer.byteLength(JSON.stringify(entry));
    if (size > MAX_ENTRY_BYTES) throw new RangeError('node log entry limit exceeded');
    let evicted = 0;
    while (this.entries.length >= MAX_ENTRIES || this.bytes + size > MAX_BYTES) {
      this.bytes -= this.entries.shift().size;
      evicted++;
    }
    this.entries.push({ entry, size });
    this.bytes += size;
    this.version++;
    return evicted;
  }

  clear() {
    if (!this.entries.length) return;
    this.entries = [];
    this.bytes = 0;
    this.version++;
  }

  values() {
    return this.entries.map(({ entry }) => entry);
  }
}

function encodeLogs(entries, key, lease) {
  const serialized = JSON.stringify(entries);
  return JSON.stringify(key ? { lease, encrypted: encrypt(serialized, key) } : { lease, logs: entries });
}

function decodeLogs(value, key, lease) {
  if (typeof value !== 'string' || Buffer.byteLength(value) > MAX_WIRE_BYTES) {
    throw new RangeError('node log record limit exceeded');
  }
  const record = JSON.parse(value);
  if (!record || typeof record !== 'object') throw new TypeError('invalid node log record');
  if (record.lease !== lease) return [];
  if (record.encrypted && !key) return null;
  const entries = record.encrypted ? JSON.parse(decrypt(record.encrypted, key)) : record.logs;
  if (!Array.isArray(entries) || entries.length > MAX_ENTRIES) throw new TypeError('invalid node log record');
  let bytes = 0;
  for (const entry of entries) {
    if (!entry || !isNodeId(entry.id) || !['warn', 'error'].includes(entry.level) ||
        !Number.isSafeInteger(entry.timestamp) || entry.timestamp < 0 || typeof entry.text !== 'string' ||
        Object.keys(entry).some((field) => !['id', 'level', 'timestamp', 'text'].includes(field))) {
      throw new TypeError('invalid node log record');
    }
    const size = Buffer.byteLength(JSON.stringify(entry));
    bytes += size;
    if (size > MAX_ENTRY_BYTES || bytes > MAX_BYTES) throw new RangeError('node log record limit exceeded');
  }
  return entries;
}

module.exports = { LogCache, encodeLogs, decodeLogs };
