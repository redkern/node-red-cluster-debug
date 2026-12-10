'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { LogCache, encodeLogs, decodeLogs } = require('../../lib/logs');

test('node logs retain bounded redacted text without traversing arbitrary objects or getters', () => {
  const cache = new LogCache();
  cache.add({ id: 'node.1', level: 30, timestamp: 1, msg: 'password=secret Bearer example' });
  cache.add({ id: 'node.1', level: 20, timestamp: 2, msg: new Error('token=secret') });
  cache.add({ id: 'node.1', level: 30, timestamp: 3, msg: { get payload() { throw new Error('read payload'); } } });
  cache.add({ id: 'node.1', level: 30, timestamp: 4, get msg() { throw new Error('read getter'); } });
  cache.add({ id: 'node.1', level: 40, msg: 'ignored' });
  assert.deepEqual(cache.values().map((entry) => entry.text), [
    'password=[REDACTED] Bearer [REDACTED]', 'token=[REDACTED]',
    '[non-text log omitted]', '[non-text log omitted]'
  ]);
  assert.throws(() => cache.add({ id: 'node.1', level: 30, msg: 'x'.repeat(8192) }), /limit/);
  for (let index = 0; index < 1000; index++) {
    cache.add({ id: 'node.1', level: 30, timestamp: index, msg: String(index) });
  }
  assert.equal(cache.values().length, 1000);
  assert.equal(cache.values()[0].text, '0');
  assert.equal(cache.add({ id: 'node.1', level: 30, timestamp: 1000, msg: 'new' }), 1);
  assert.equal(cache.values()[0].text, '1');
  cache.clear();
  assert.deepEqual(cache.values(), []);
});

test('node logs are lease-isolated, encrypted when configured, and validated on read', () => {
  const entries = [{ id: 'node.1', level: 'warn', timestamp: 1, text: 'message' }];
  const key = Buffer.alloc(32, 1);
  const value = encodeLogs(entries, key, 'lease');
  assert.doesNotMatch(value, /message/);
  assert.deepEqual(decodeLogs(value, key, 'lease'), entries);
  assert.deepEqual(decodeLogs(value, key, 'other'), []);
  assert.equal(decodeLogs(value, null, 'lease'), null);
  assert.throws(() => decodeLogs(encodeLogs([{ ...entries[0], msg: 'payload' }], null, 'lease'), null, 'lease'), /invalid/);
  assert.throws(() => decodeLogs(encodeLogs([{ ...entries[0], text: 'x'.repeat(8192) }], null, 'lease'), null, 'lease'), /limit/);
});
