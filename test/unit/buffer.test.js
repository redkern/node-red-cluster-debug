'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { EventBuffer, flushBuffer, FLUSH_SCRIPT } = require('../../lib/buffer.js');
const { createKeys } = require('../../lib/keys.js');
const tokens = new Map([['node-1', 'activation'], ['node-2', 'activation'], ['old.abc', 'activation']]);

test('CDB-BUD-1 batches a node stream into one Redis pipeline and rejects oversized backlog', async () => {
  const buffer = new EventBuffer({ maxRecords: 2, maxBytes: 1024 });
  const keys = createKeys('orders');
  assert.equal(buffer.push('node-1', { msg: 1, activation: 'activation' }, 1), true);
  assert.equal(buffer.push('node-1', { msg: 2, activation: 'activation' }, 2), true);
  assert.equal(buffer.push('node-1', { msg: 3, activation: 'activation' }, 3), false);
  const commands = [];
  const client = {
    pipeline() {
      return {
        eval(...args) { commands.push(args); return this; },
        async exec() { return [[null, 2], [null, 1]]; }
      };
    }
  };
  let published = 0;
  const result = await flushBuffer(client, buffer, keys, (count) => { published += count; }, () => {}, 'pod', 'lease', tokens);
  assert.equal(commands.length, 2);
  assert.equal(commands[0][0], FLUSH_SCRIPT);
  assert.equal(commands[0][1], 4);
  assert.equal(commands[0][2], keys.events('node-1'));
  assert.match(FLUSH_SCRIPT, /SISMEMBER/);
  assert.match(FLUSH_SCRIPT, /PEXPIRE/);
  assert.equal(published, 2);
  assert.equal(result.published, 2);
});

test('CDB-ACT-8 clears only the disabled node backlog', () => {
  const buffer = new EventBuffer();
  buffer.push('node-1', { msg: 1 });
  buffer.push('node-2', { msg: 2 });
  buffer.clearNode('node-1');
  assert.equal(buffer.size, 1);
  assert.equal(buffer.take().batches.has('node-2'), true);
});

test('legacy Node-RED node IDs can be flushed to their Redis stream', async () => {
  const buffer = new EventBuffer();
  buffer.push('old.abc', { msg: 1, activation: 'activation' });
  let stream;
  const client = {
    pipeline() {
      return {
        eval(_script, _count, key) { stream = key; return this; },
        async exec() { return [[null, 1]]; }
      };
    }
  };
  await flushBuffer(client, buffer, createKeys('orders'), () => {}, () => {}, 'pod', 'lease', tokens);
  assert.equal(stream, 'rk:cdbg:{orders}:events:old.abc');
});

test('CDB-BUD-4 reports individual pipeline errors and retains dropped notifications for retry', async () => {
  const buffer = new EventBuffer();
  buffer.push('node-1', { msg: 1, activation: 'activation' });
  buffer.noteDropped('node-2', 4);
  const failure = new Error('Redis command failed');
  const client = {
    pipeline() {
      return {
        eval() { return this; },
        async exec() { return [[failure, null], [failure, null]]; }
      };
    }
  };
  const reports = [];
  const result = await flushBuffer(client, buffer, createKeys('orders'), () => {}, (count, error) => {
    reports.push({ count, error });
  }, 'pod', 'lease', tokens);
  assert.equal(result.dropped, 1);
  assert.deepEqual(reports, [{ count: 1, error: failure }]);
  assert.deepEqual([...buffer.take().dropped], [['node-1', 1], ['node-2', 4]]);
});

test('a successfully published loss notification does not increment debug-message counts', async () => {
  const buffer = new EventBuffer();
  buffer.noteDropped('node-1', 4);
  const client = {
    pipeline() {
      return { eval() { return this; }, async exec() { return [[null, 1]]; } };
    }
  };
  let published = 0;
  const result = await flushBuffer(client, buffer, createKeys('orders'), (count) => { published += count; }, () => {}, 'pod', 'lease', tokens);
  assert.equal(published, 0);
  assert.equal(result.published, 0);
  assert.equal(buffer.take().dropped.size, 0);
});

test('CDB-BUD-4 reports a failed loss notification without double-counting losses', async () => {
  const buffer = new EventBuffer();
  buffer.noteDropped('node-1', 4);
  const client = {
    pipeline() {
      return {
        eval() { return this; },
        async exec() { return []; }
      };
    }
  };
  const reports = [];
  await flushBuffer(client, buffer, createKeys('orders'), () => {}, (count, error) => {
    reports.push({ count, error });
  }, 'pod', 'lease', tokens);
  assert.equal(reports.length, 1);
  assert.equal(reports[0].count, 0);
  assert.match(reports[0].error.message, /pipeline returned no result/);
  assert.deepEqual([...buffer.take().dropped], [['node-1', 4]]);
});

test('a failed old-lease flush does not carry loss notifications into a new lease', async () => {
  const buffer = new EventBuffer();
  buffer.push('node-1', { msg: 1, activation: 'activation' });
  buffer.noteDropped('node-2', 4);
  const failure = new Error('Redis unavailable');
  const client = {
    pipeline() {
      return { eval() { return this; }, async exec() { throw failure; } };
    }
  };
  const reports = [];
  await flushBuffer(client, buffer, createKeys('orders'), () => {}, (count, error) => {
    reports.push({ count, error });
  }, 'pod', 'old-lease', tokens, () => false);
  assert.deepEqual(reports, [{ count: 1, error: failure }]);
  assert.equal(buffer.take().dropped.size, 0);
});

test('a stale activation is not written even if the node has been re-enabled', async () => {
  const buffer = new EventBuffer();
  buffer.push('node-1', { msg: 'old', activation: 'old-activation' });
  buffer.push('node-1', { msg: 'new', activation: 'activation' });
  const commands = [];
  const client = {
    pipeline() {
      return {
        eval(...args) { commands.push(args); return this; },
        async exec() { return [[null, 1]]; }
      };
    }
  };
  await flushBuffer(client, buffer, createKeys('orders'), () => {}, () => {}, 'pod', 'lease', tokens);
  assert.equal(commands.length, 1);
  assert.equal(commands[0][7], '1');
  assert.equal(commands[0][9], 'activation');
  assert.equal(JSON.parse(commands[0].at(-1)).msg, 'new');
});
