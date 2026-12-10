'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { compare, validateRelayRecords } = require('../../scripts/bench');

test('CDB-BUD-6 compares median throughput and fails strictly above five percent loss', () => {
  assert.equal(compare([1000, 1000, 1200], [950, 950, 940]).passed, true);
  assert.equal(compare([1000, 1000, 1200], [949, 949, 940]).passed, false);
  assert.equal(compare([1000, 1000, 1200], [1100, 1100, 1200]).lossPercent, -10);
  assert.throws(() => compare([0], [1]), /positive finite/);
});

test('benchmark rejects missing, duplicate, reordered, and non-debug relay records', () => {
  const entry = (number, options = {}) => ['1-0', ['ts', '123', 'record', JSON.stringify({
    nodeId: 'debug1',
    pod: 'enabled',
    encoded: JSON.stringify({ id: 'debug1', topic: String(number), msg: 'x'.repeat(1000) }),
    ...options
  })]];
  assert.doesNotThrow(() => validateRelayRecords([entry(1), entry(2)], 2, 'enabled'));
  assert.throws(() => validateRelayRecords([entry(1)], 2, 'enabled'), /count/);
  assert.throws(() => validateRelayRecords([entry(1), entry(1)], 2, 'enabled'), /duplicated/);
  assert.throws(() => validateRelayRecords([entry(2), entry(1)], 2, 'enabled'), /reordered/);
  assert.throws(() => validateRelayRecords([entry(1), entry(2, { kind: 'dropped' })], 2, 'enabled'), /corrupted/);
  assert.throws(() => validateRelayRecords([entry(1), entry(2, { pod: 'other' })], 2, 'enabled'), /corrupted/);
  assert.throws(() => validateRelayRecords([entry(1, {
    encoded: JSON.stringify({ id: 'debug1', topic: '1', msg: 'truncated' })
  })], 1, 'enabled'), /corrupted/);
  assert.throws(() => validateRelayRecords([['1-0', ['record', '{']]], 1, 'enabled'), /invalid/);
  assert.throws(() => validateRelayRecords([['1-0', ['ts', '123']]], 1, 'enabled'), /invalid stream fields/);
});
