'use strict';

const { encrypt, decrypt, redactValue } = require('./codec');
const { isNodeId } = require('./keys');

const MAX_NODES = 10000;
const MAX_BYTES = 1024 * 1024;
const MAX_STATUS_BYTES = 8192;
const MAX_WIRE_BYTES = 4 * Math.ceil((MAX_BYTES + MAX_NODES + 30) / 3) + 256;

class StatusCache {
  constructor() {
    this.entries = new Map();
    this.bytes = 0;
    this.version = 0;
  }

  update(event) {
    if (!isNodeId(event?.id) ||
        !event.status || typeof event.status !== 'object') {
      throw new TypeError('invalid node status event');
    }
    const status = {};
    for (const field of ['fill', 'shape', 'text']) {
      const descriptor = Object.getOwnPropertyDescriptor(event.status, field);
      if (!descriptor) continue;
      if (!Object.hasOwn(descriptor, 'value')) {
        throw new TypeError(`invalid node status ${field}`);
      }
      if (descriptor.value === undefined || descriptor.value === null) continue;
      if (typeof descriptor.value !== 'string') throw new TypeError(`invalid node status ${field}`);
      status[field] = descriptor.value;
    }
    const entry = { id: event.id, status: redactValue(status) };
    const size = Buffer.byteLength(JSON.stringify(entry));
    const previous = this.entries.get(event.id);
    if (size > MAX_STATUS_BYTES || (!previous && this.entries.size >= MAX_NODES) ||
        this.bytes - (previous?.size || 0) + size > MAX_BYTES) {
      throw new RangeError('node status cache limit exceeded');
    }
    this.entries.set(event.id, { entry, size });
    this.bytes += size - (previous?.size || 0);
    this.version++;
  }

  clear() {
    if (!this.entries.size) return;
    this.entries.clear();
    this.bytes = 0;
    this.version++;
  }

  values() {
    return [...this.entries.values()].map(({ entry }) => entry);
  }
}

function encodeStatuses(entries, key, lease) {
  const serialized = JSON.stringify(entries);
  return JSON.stringify(key ? { lease, encrypted: encrypt(serialized, key) } : { lease, statuses: entries });
}

function decodeStatuses(value, key, lease) {
  if (typeof value !== 'string' || Buffer.byteLength(value) > MAX_WIRE_BYTES) {
    throw new RangeError('status record limit exceeded');
  }
  const record = JSON.parse(value);
  if (!record || typeof record !== 'object') throw new TypeError('invalid status record');
  if (lease !== undefined && record.lease !== lease) return [];
  if (record.encrypted && !key) return null;
  const statuses = record.encrypted ? JSON.parse(decrypt(record.encrypted, key)) : record.statuses;
  if (!Array.isArray(statuses) || statuses.length > MAX_NODES) throw new TypeError('invalid status record');
  let bytes = 0;
  const ids = new Set();
  for (const entry of statuses) {
    if (!entry || !isNodeId(entry.id) || ids.has(entry.id) ||
        Object.keys(entry).some((field) => !['id', 'status'].includes(field)) ||
        !entry.status || typeof entry.status !== 'object' || Array.isArray(entry.status) ||
        Object.keys(entry.status).some((field) => !['fill', 'shape', 'text'].includes(field) ||
          typeof entry.status[field] !== 'string')) {
      throw new TypeError('invalid status record');
    }
    ids.add(entry.id);
    const size = Buffer.byteLength(JSON.stringify(entry));
    bytes += size;
    if (size > MAX_STATUS_BYTES || bytes > MAX_BYTES) throw new RangeError('status record limit exceeded');
  }
  return statuses;
}

module.exports = { StatusCache, encodeStatuses, decodeStatuses };
