'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  createDebugPayload,
  encodeDebugPayload,
  publishPayload,
  decrypt,
  redactValue
} = require('../../lib/codec.js');

function fakeRED() {
  const published = [];
  return {
    published,
    util: {
      getMessageProperty(message, property) {
        return property.split('.').reduce((value, key) => value?.[key], message);
      },
      encodeObject(value) {
        return value;
      }
    },
    comms: { publish(topic, value) { published.push({ topic, value }); } }
  };
}

test('CDB-SRC-1 mirrors the configured message property and redacts credential-like values', () => {
  const RED = fakeRED();
  const node = { id: 'debug-1', z: 'tab-1', name: 'Inspect', _flow: { path: 'tab-1' } };
  const payload = createDebugPayload(RED, node, {
    name: 'Inspect',
    complete: 'payload.user',
    tosidebar: true
  }, {
    topic: 'orders',
    payload: { user: { name: 'Ada', password: 'example' } }
  }, 1000);
  assert.deepEqual(payload.msg, { name: 'Ada', password: '[REDACTED]' });
  assert.equal(payload.property, 'payload.user');
  assert.equal(payload.topic, 'orders');
});

test('CDB-SRC-1 evaluates JSONata debug targets without adding a property label', async () => {
  const RED = fakeRED();
  RED.util.prepareJSONataExpression = (source) => ({ source });
  RED.util.evaluateJSONataExpression = (expression, _message, done) => done(null, { result: expression.source });
  const payload = await createDebugPayload(RED, { id: 'debug-1' }, {
    targetType: 'jsonata',
    complete: 'payload.value'
  }, { payload: { value: 5 } }, 1000, new Map());
  assert.deepEqual(payload.msg, { result: 'payload.value' });
  assert.equal(Object.hasOwn(payload, 'property'), false);
});

test('CDB-SEC-2 encrypts encoded content with authenticated AES-256-GCM and relays it', () => {
  const RED = fakeRED();
  const key = Buffer.alloc(32, 9);
  const encoded = encodeDebugPayload(RED, { id: 'node-1', msg: { payload: 'secret' } }, 1000, key);
  assert.equal(encoded.encoded, undefined);
  assert.deepEqual(JSON.parse(decrypt(encoded.encrypted, key)), { id: 'node-1', msg: { payload: 'secret' } });
  assert.throws(() => decrypt(encoded.encrypted, Buffer.alloc(32, 8)));
  publishPayload(RED, { nodeId: 'node-1', encrypted: encoded.encrypted, pod: 'worker-a' }, 'worker-a', null);
  assert.equal(RED.published[0].topic, 'debug');
  assert.equal(RED.published[0].value.msg, 'encrypted');
  assert.equal(RED.published[0].value.redkernCdbgPod, 'worker-a');
  publishPayload(RED, { nodeId: 'node-1', encrypted: encoded.encrypted }, 'worker-b', key);
  assert.equal(RED.published[1].value.redkernCdbgPod, 'worker-b');
  assert.equal(RED.published[1].value.name, 'node-1 · worker-b');
});

test('CDB-SEC-4 redaction does not traverse getters', () => {
  let reads = 0;
  const value = {};
  Object.defineProperty(value, 'password', { enumerable: true, get() { reads++; return 'secret'; } });
  assert.deepEqual(redactValue(value), { password: '[REDACTED]' });
  assert.equal(reads, 0);
});
