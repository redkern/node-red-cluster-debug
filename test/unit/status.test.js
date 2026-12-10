'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { StatusCache, encodeStatuses, decodeStatuses } = require('../../lib/status');

test('CDB-SRC-2 keeps only the latest sanitized status and never reads msg or credentials', () => {
  const cache = new StatusCache();
  const event = {
    id: 'legacy.1',
    status: { fill: 'green', shape: 'dot', text: 'token=private', credentials: { password: 'private' } },
    get msg() { throw new Error('message must not be accessed'); }
  };
  cache.update(event);
  assert.deepEqual(cache.values(), [{ id: 'legacy.1', status: { fill: 'green', shape: 'dot', text: 'token=[REDACTED]' } }]);
  cache.update({ id: 'legacy.1', status: {} });
  assert.deepEqual(cache.values(), [{ id: 'legacy.1', status: {} }]);
  cache.clear();
  assert.deepEqual(cache.values(), []);
});

test('status transport encrypts content when configured and validates incoming records', () => {
  const key = Buffer.alloc(32, 7);
  const entries = [{ id: 'a', status: { text: 'private-status' } }];
  const encrypted = encodeStatuses(entries, key);
  assert.doesNotMatch(encrypted, /private-status/);
  assert.deepEqual(decodeStatuses(encrypted, key), entries);
  assert.equal(decodeStatuses(encrypted, null), null);
  assert.throws(() => decodeStatuses(encrypted, Buffer.alloc(32, 8)));
  assert.throws(() => decodeStatuses('{"statuses":"bad"}', null), /invalid status record/);
  assert.throws(() => decodeStatuses(JSON.stringify({ statuses: [
    { id: 'a', status: {}, msg: 'not status data' }
  ] }), null), /invalid status record/);
  assert.throws(() => decodeStatuses(JSON.stringify({ statuses: [
    { id: 'a', status: { text: 'x'.repeat(9000) } }
  ] }), null), /status record limit/);
  assert.throws(() => decodeStatuses(JSON.stringify({ statuses: [
    { id: 'a', status: {} }, { id: 'a', status: {} }
  ] }), null), /invalid status record/);
  const leased = encodeStatuses(entries, key, 'lease-a');
  assert.deepEqual(decodeStatuses(leased, key, 'lease-a'), entries);
  assert.deepEqual(decodeStatuses(leased, key, 'lease-b'), []);
});

test('oversized status and getters are rejected rather than traversed', () => {
  const cache = new StatusCache();
  assert.throws(() => cache.update({ id: 'a', status: { text: 'x'.repeat(9000) } }), /limit/);
  const status = {};
  Object.defineProperty(status, 'text', { get() { throw new Error('getter called'); } });
  assert.throws(() => cache.update({ id: 'a', status }), /invalid node status text/);
});

test('status transport preserves a full cache and rejects oversized pod records', () => {
  const cache = new StatusCache();
  for (let index = 0; index < 10000; index++) {
    cache.update({ id: `node-${index}`, status: { text: 'healthy' } });
  }
  const entries = cache.values();
  const key = Buffer.alloc(32, 3);
  assert.deepEqual(decodeStatuses(encodeStatuses(entries, null), null), entries);
  assert.deepEqual(decodeStatuses(encodeStatuses(entries, key), key), entries);
  assert.throws(() => cache.update({ id: 'extra', status: {} }), /limit/);
  assert.throws(() => decodeStatuses(JSON.stringify({ statuses: [
    ...entries, { id: 'extra', status: {} }
  ] }), null), /invalid status record/);
  const excessive = Array.from({ length: 220 }, (_, index) => ({
    id: `node-${index}`, status: { text: 'x'.repeat(5000) }
  }));
  assert.throws(() => decodeStatuses(JSON.stringify({ statuses: excessive }), null), /status record limit/);
  const fullBytes = new StatusCache();
  for (let index = 0; index < 128; index++) {
    const id = `node-${index}`;
    const overhead = Buffer.byteLength(JSON.stringify({ id, status: { text: '' } }));
    fullBytes.update({ id, status: { text: 'x'.repeat(8192 - overhead) } });
  }
  assert.equal(fullBytes.bytes, 1024 * 1024);
  assert.deepEqual(decodeStatuses(encodeStatuses(fullBytes.values(), key, 'lease-a'), key, 'lease-a'), fullBytes.values());
  assert.throws(() => fullBytes.update({ id: 'one-more', status: {} }), /limit/);
});
