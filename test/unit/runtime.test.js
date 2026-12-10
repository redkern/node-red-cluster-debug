'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const {
  start, startMaster, startWorker, ACTIVE_SCRIPT, ACTIVE_READ_SCRIPT, parseStreamRecord, getFlowConfig,
  getSoftLimit, installCatchErrorHook
} = require('../../lib/runtime.js');
const { LogCache } = require('../../lib/logs.js');

test('CDB-MNY-9 warns only above either limit and ranks at most three active nodes', () => {
  const nodes = [
    { id: 'b', messagesPerMinute: 4 }, { id: 'a', messagesPerMinute: 4 },
    { id: 'c', messagesPerMinute: 2 }, { id: 'd', messagesPerMinute: 0 }
  ];
  assert.deepEqual(getSoftLimit(nodes, { softMaxNodes: 4, softMaxRate: 10 }), {
    active: false, nodes: 4, rate: 10, nodeLimit: 4, rateLimit: 10, noisiest: ['a', 'b', 'c']
  });
  assert.equal(getSoftLimit(nodes, { softMaxNodes: 3, softMaxRate: 10 }).active, true);
  assert.equal(getSoftLimit(nodes, { softMaxNodes: 4, softMaxRate: 9 }).active, true);
  assert.deepEqual(getSoftLimit([], { softMaxNodes: 0, softMaxRate: 0 }).noisiest, []);
});

function makeRED(settings = {}) {
  const events = new EventEmitter();
  const logs = [];
  const hooks = new Map();
  const RED = {
    settings,
    events,
    log: {
      info(message) { logs.push(['info', message]); },
      warn(message) { logs.push(['warn', message]); },
      error(message) { logs.push(['error', message]); },
      debug(message) { logs.push(['debug', message]); }
    },
    hooks: {
      add(name, handler) { hooks.set(name, handler); },
      remove(name) { hooks.delete(name); }
    }
  };
  return { RED, logs, hooks };
}

test('Catch errors observe only validated error metadata while a viewer is present', () => {
  const { RED, logs, hooks } = makeRED();
  const cache = new LogCache();
  let viewer = true;
  const remove = installCatchErrorHook(RED, cache, () => viewer, {
    warn(message) { logs.push(['warn', message]); }
  });
  let payloadReads = 0;
  const errorMessage = {
    _msgid: 'message-1',
    get payload() { payloadReads++; throw new Error('payload must not be read'); },
    error: { message: 'caught failure', source: { id: 'source-node', count: 1 } }
  };
  const catchEvent = () => ({
    destination: { node: { type: 'catch' } },
    msg: errorMessage
  });
  const handler = hooks.get('onReceive.redkern-cdbg-catch');

  handler(catchEvent());
  handler(catchEvent());
  assert.equal(cache.values().length, 1);
  assert.deepEqual(cache.values()[0], {
    id: 'source-node', level: 'error', timestamp: cache.values()[0].timestamp, text: 'caught failure'
  });
  assert.equal(payloadReads, 0);

  handler({ destination: { node: { type: 'function' } }, msg: errorMessage });
  viewer = false;
  handler(catchEvent());
  assert.equal(cache.values().length, 1);
  remove();
  assert.equal(hooks.has('onReceive.redkern-cdbg-catch'), false);
});

test('CDB-CFG-0 disabled plugin creates no Redis clients or hooks', () => {
  const { RED, logs, hooks } = makeRED();
  let clients = 0;
  const result = start(RED, { createRedisClient() { clients++; } });
  assert.equal(result.state, 'disabled');
  assert.equal(result.reason, 'CDBG_DISABLED');
  assert.equal(clients, 0);
  assert.equal(hooks.size, 0);
  assert.match(logs[0][1], /CDBG_DISABLED/);
});

test('CDB-CFG-1 invalid enabled configuration fails closed before connecting', () => {
  const { RED, logs, hooks } = makeRED({ redkernCdbgEnabled: true });
  let clients = 0;
  const result = start(RED, { createRedisClient() { clients++; } });
  assert.equal(result.state, 'disabled');
  assert.equal(result.reason, 'CDBG_CONFIG_INVALID');
  assert.equal(clients, 0);
  assert.equal(hooks.size, 0);
  assert.match(logs[0][1], /CDBG_CONFIG_INVALID/);
});

test('CDB-CFG-2 master without adminAuth fails closed before connecting', () => {
  const { RED, logs, hooks } = makeRED({
    redkernCdbgEnabled: true,
    redkernClusterDebugRole: 'master',
    redkernClusterDebugInstance: 'orders',
    redkernClusterDebugRedisUrl: 'redis://127.0.0.1:6379'
  });
  let clients = 0;
  const result = start(RED, { createRedisClient() { clients++; } });
  assert.equal(result.state, 'disabled');
  assert.equal(result.reason, 'ADMIN_AUTH_REQUIRED');
  assert.equal(clients, 0);
  assert.equal(hooks.size, 0);
  assert.match(logs[0][1], /CDBG_ADMIN_AUTH_REQUIRED/);
});

test('a Redis client created before a startup failure is closed', () => {
  const { RED, logs } = makeRED({
    redkernCdbgEnabled: true,
    redkernClusterDebugRole: 'worker',
    redkernClusterDebugInstance: 'orders',
    redkernClusterDebugRedisUrl: 'redis://127.0.0.1:6379'
  });
  let created = 0;
  let closed = 0;
  const result = start(RED, {
    createRedisClient() {
      created++;
      if (created === 2) throw new Error('subscriber setup failed');
      return { force() { closed++; } };
    }
  });
  assert.equal(result.state, 'disabled');
  assert.equal(result.reason, 'CDBG_REDIS_START_FAILED');
  assert.equal(closed, 1);
  assert.ok(logs.some(([level, message]) => level === 'error' && message.includes('subscriber setup failed')));
});

test('CDB-ACT-3 active state uses an expiring sentinel for an empty enabled set', () => {
  assert.match(ACTIVE_SCRIPT, /EXPIRE/);
  assert.match(ACTIVE_SCRIPT, /__none__/);
  assert.match(ACTIVE_SCRIPT, /PUBLISH/);
});

test('CDB-MST-1 parses stream fields into a record without altering its payload', () => {
  const record = { nodeId: 'debug-1', timestamp: 123, encoded: '{"msg":1}' };
  assert.deepEqual(parseStreamRecord(['ts', '123', 'record', JSON.stringify(record)]), record);
  assert.equal(parseStreamRecord(['ts', '123']), null);
});

test('CDB-ACT-5 and CDB-BUD-1 buffer an active worker debug message and flush asynchronously', async () => {
  const { RED, hooks } = makeRED({ debugMaxLength: 1000 });
  let encoded = 0;
  const debugNode = { id: 'debug-1', z: 'tab-1', type: 'debug', active: true, name: 'Inspect' };
  RED.nodes = {
    getFlows() { return { rev: 'rev-a', flows: [{ id: 'debug-1', type: 'debug', complete: 'payload', tosidebar: true }] }; },
    getNode() { return debugNode; }
  };
  RED.util = {
    getMessageProperty(message, property) { return message[property]; },
    encodeObject(value) { encoded++; return value; }
  };
  RED.comms = { publish() {} };
  const commands = [];
  const sharedClient = {
    status: 'ready',
    on() {},
    async get() { return 'lease'; },
    async pttl(key) { return key.endsWith(':viewers') ? 30000 : 60000; },
    async smembers() { return ['debug-1']; },
    async eval(script) { return script === ACTIVE_READ_SCRIPT ? [60000, ['debug-1', 'activation'], '1'] : 1; },
    async set() {},
    async del() {},
    pipeline() {
      return {
        eval(...args) { commands.push(args); return this; },
        async exec() { return commands.map(() => [null, 1]); }
      };
    }
  };
  const subscriberClient = new EventEmitter();
  subscriberClient.status = 'ready';
  subscriberClient.subscribe = async () => {};
  const keys = require('../../lib/keys.js').createKeys('orders');
  const runtime = startWorker(RED, {
    config: { pod: 'worker-a', instance: 'orders', encryptKey: null },
    keys,
    handles: {
      get(role) {
        return role === 'shared' ? { client: sharedClient } : { client: subscriberClient };
      }
    },
    log: { info() {}, warn() {}, error() {} }
  });
  await new Promise((resolve) => setTimeout(resolve, 10));
  hooks.get('onReceive.redkern-cdbg')({
    destination: { node: { ...debugNode, id: '!__none__' } },
    get msg() { throw new Error('invalid node message must not be accessed'); }
  });
  assert.equal(encoded, 0);
  hooks.get('onReceive.redkern-cdbg')({
    destination: { node: debugNode },
    msg: { payload: 'self-status', status: { source: { id: 'debug-1' } } }
  });
  assert.equal(runtime.buffer.size, 0);
  assert.equal(encoded, 0);
  hooks.get('onReceive.redkern-cdbg')({
    destination: { node: debugNode },
    msg: { payload: { order: 1 } }
  });
  assert.equal(runtime.buffer.size, 1);
  assert.equal(encoded, 1);
  await new Promise((resolve) => setTimeout(resolve, 130));
  assert.equal(commands.length, 1);
  const serializedRecord = commands[0].at(-1);
  assert.deepEqual(JSON.parse(serializedRecord).encoded && JSON.parse(JSON.parse(serializedRecord).encoded).msg, { order: 1 });
  await runtime.close();
});

test('CDB-ACT-6 does not inspect or encode messages without a viewer lease', async () => {
  const { RED, hooks } = makeRED();
  let encoded = 0;
  const debugNode = { id: 'debug-1', type: 'debug', active: true };
  RED.nodes = {
    getFlows() { return { flows: [{ id: 'debug-1', type: 'debug', complete: 'payload' }] }; },
    getNode() { return debugNode; }
  };
  RED.util = {
    getMessageProperty(message, property) { return message[property]; },
    encodeObject(value) { encoded++; return value; }
  };
  const sharedClient = {
    status: 'ready',
    on() {},
    async get() { return null; },
    async pttl(key) { return key.endsWith(':viewers') ? -2 : 60000; },
    async smembers() { return ['debug-1']; },
    async eval(script) { return script === ACTIVE_READ_SCRIPT ? [60000, ['debug-1', 'activation'], '1'] : 1; },
    async set() {},
    async del() {},
    pipeline() { return { eval() { return this; }, async exec() { return []; } }; }
  };
  const subscriberClient = new EventEmitter();
  subscriberClient.status = 'ready';
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker-a', instance: 'orders', encryptKey: null },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: {
      get(role) {
        return role === 'shared' ? { client: sharedClient } : { client: subscriberClient };
      }
    },
    log: { info() {}, warn() {}, error() {} }
  });
  await new Promise((resolve) => setTimeout(resolve, 10));
  hooks.get('onReceive.redkern-cdbg')({ destination: { node: debugNode }, msg: { payload: 'not-read' } });
  RED.events.emit('node-status', { id: 'debug-1', get status() { throw new Error('status must not be read'); } });
  assert.equal(encoded, 0);
  assert.equal(runtime.buffer.size, 0);
  await runtime.close();
});

test('worker discards buffered and asynchronous messages from a replaced viewer lease', async () => {
  const { RED, hooks } = makeRED();
  const node = { id: 'debug-1', type: 'debug', active: true };
  RED.nodes = { getFlows: () => ({ flows: [
    { id: node.id, type: 'debug', complete: 'payload', targetType: 'jsonata' }
  ] }) };
  let resolveExpression;
  RED.util = {
    prepareJSONataExpression: () => ({}),
    evaluateJSONataExpression: (_expression, _msg, callback) => { resolveExpression = callback; },
    encodeObject: (value) => value
  };
  let lease = 'old-lease';
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  sharedClient.get = async () => lease;
  sharedClient.pttl = async () => 30000;
  sharedClient.smembers = async () => [node.id];
  sharedClient.set = async () => {};
  sharedClient.del = async () => {};
  sharedClient.eval = async (script) => script === ACTIVE_READ_SCRIPT ? [60000, ['debug-1', 'activation'], '1'] : 1;
  let published = 0;
  sharedClient.pipeline = () => ({
    eval() { published++; return this; },
    async exec() { return [[null, 1]]; }
  });
  const subscriberClient = new EventEmitter();
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker', instance: 'orders', encryptKey: null },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: new Map([['shared', { client: sharedClient }], ['subscriber', { client: subscriberClient }]]),
    log: { info() {}, warn() {}, error() {} }
  });
  try {
    await new Promise((resolve) => setTimeout(resolve, 10));
    hooks.get('onReceive.redkern-cdbg')({ destination: { node }, msg: { payload: 'old' } });
    runtime.buffer.push(node.id, { lease: 'old-lease' });
    sharedClient.status = 'wait';
    lease = 'new-lease';
    await new Promise((resolve) => setTimeout(resolve, 1100));
    sharedClient.status = 'ready';
    await new Promise((resolve) => setTimeout(resolve, 1000));
    resolveExpression(null, 'old');
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(runtime.buffer.size, 0);
    assert.equal(published, 0);
  } finally {
    await runtime.close();
  }
});

test('worker discards old activation data and ignores stale active-state messages', async () => {
  const { RED, hooks } = makeRED();
  const node = { id: 'debug-1', type: 'debug', active: true };
  RED.nodes = { getFlows: () => ({ flows: [
    { id: node.id, type: 'debug', complete: 'payload', targetType: 'jsonata' }
  ] }) };
  let resolveExpression;
  RED.util = {
    prepareJSONataExpression: () => ({}),
    evaluateJSONataExpression: (_expression, _msg, callback) => { resolveExpression = callback; },
    encodeObject: (value) => value
  };
  const keys = require('../../lib/keys.js').createKeys('orders');
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  sharedClient.get = async () => 'lease';
  sharedClient.pttl = async () => 30000;
  sharedClient.eval = async (script) => script === ACTIVE_READ_SCRIPT ? [60000, [node.id, 'old'], '1'] : 1;
  sharedClient.set = async () => {};
  sharedClient.del = async () => {};
  const subscriberClient = new EventEmitter();
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker', instance: 'orders', encryptKey: null }, keys,
    handles: new Map([['shared', { client: sharedClient }], ['subscriber', { client: subscriberClient }]]),
    log: { info() {}, warn() {}, error() {} }
  });
  try {
    await new Promise((resolve) => setTimeout(resolve, 10));
    hooks.get('onReceive.redkern-cdbg')({ destination: { node }, msg: { payload: 'old' } });
    runtime.buffer.push(node.id, { activation: 'old' });
    subscriberClient.emit('message', keys.activeChanged, JSON.stringify({ version: 2, tokens: { 'debug-1': 'new' } }));
    subscriberClient.emit('message', keys.activeChanged, JSON.stringify({ version: 1, tokens: { 'debug-1': 'old' } }));
    resolveExpression(null, 'old');
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(runtime.buffer.size, 0);
    hooks.get('onReceive.redkern-cdbg')({ destination: { node }, msg: { payload: 'new' } });
    resolveExpression(null, 'new');
    await new Promise((resolve) => setImmediate(resolve));
    const records = runtime.buffer.take().batches.get(node.id);
    assert.equal(JSON.parse(records[0].record).activation, 'new');
  } finally {
    await runtime.close();
  }
});

test('a delayed Redis state read cannot overwrite a newer active-state notification', async () => {
  const { RED, hooks } = makeRED();
  const node = { id: 'debug-1', type: 'debug', active: true };
  RED.nodes = { getFlows: () => ({ flows: [{ id: node.id, type: 'debug', complete: 'payload' }] }) };
  RED.util = { getMessageProperty: (msg, key) => msg[key], encodeObject: (value) => value };
  const keys = require('../../lib/keys.js').createKeys('orders');
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  sharedClient.get = async () => 'lease';
  sharedClient.pttl = async () => 30000;
  let resolveRead;
  sharedClient.eval = async (script) => script === ACTIVE_READ_SCRIPT
    ? new Promise((resolve) => { resolveRead = resolve; }) : 1;
  sharedClient.set = async () => {};
  sharedClient.del = async () => {};
  const subscriberClient = new EventEmitter();
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker', instance: 'orders', encryptKey: null }, keys,
    handles: new Map([['shared', { client: sharedClient }], ['subscriber', { client: subscriberClient }]]),
    log: { info() {}, warn() {}, error() {} }
  });
  try {
    await new Promise((resolve) => setImmediate(resolve));
    subscriberClient.emit('message', keys.activeChanged, JSON.stringify({ version: 2, tokens: { 'debug-1': 'new' } }));
    resolveRead([60000, ['debug-1', 'old'], '1']);
    await new Promise((resolve) => setImmediate(resolve));
    hooks.get('onReceive.redkern-cdbg')({ destination: { node }, msg: { payload: 'new' } });
    const records = runtime.buffer.take().batches.get(node.id);
    assert.equal(JSON.parse(records[0].record).activation, 'new');
  } finally {
    await runtime.close();
  }
});

test('worker removal unregisters its hook without deleting a replacement runtime’s Redis state', async () => {
  const { RED, hooks } = makeRED();
  RED.nodes = { getFlows() { return { flows: [] }; } };
  let deletes = 0;
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  sharedClient.get = async () => null;
  sharedClient.pttl = async () => -2;
  sharedClient.set = async () => {};
  sharedClient.del = async () => { deletes++; };
  const subscriberClient = new EventEmitter();
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker-a', instance: 'orders', encryptKey: null },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: { get(role) { return { client: role === 'shared' ? sharedClient : subscriberClient }; } },
    log: { info() {}, warn() {}, error() {} }
  });
  assert.ok(hooks.has('onReceive.redkern-cdbg'));
  await runtime.close({ cleanupRedis: false });
  assert.equal(hooks.has('onReceive.redkern-cdbg'), false);
  assert.equal(RED.events.listenerCount('node-status'), 0);
  assert.equal(RED.events.listenerCount('flows:stopped'), 0);
  assert.equal(deletes, 0);
});

test('CDB-ACT-5 does not inspect messages when the master has disabled the debug node', async () => {
  const { RED, hooks } = makeRED();
  let encoded = 0;
  const debugNode = { id: 'debug-1', type: 'debug', active: true };
  RED.nodes = {
    getFlows() { return { flows: [{ id: 'debug-1', type: 'debug', complete: 'payload' }] }; },
    getNode() { return debugNode; }
  };
  RED.util = {
    getMessageProperty(message, property) { return message[property]; },
    encodeObject(value) { encoded++; return value; }
  };
  const sharedClient = {
    status: 'ready',
    on() {},
    async get() { return 'lease'; },
    async pttl(key) { return key.endsWith(':viewers') ? 30000 : 60000; },
    async smembers() { return ['__none__']; },
    async eval(script) { return script === ACTIVE_READ_SCRIPT ? [60000, [], '1'] : 1; },
    async set() {},
    async del() {},
    pipeline() { return { eval() { return this; }, async exec() { return []; } }; }
  };
  const subscriberClient = new EventEmitter();
  subscriberClient.status = 'ready';
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker-a', instance: 'orders', encryptKey: null },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: {
      get(role) {
        return role === 'shared' ? { client: sharedClient } : { client: subscriberClient };
      }
    },
    log: { info() {}, warn() {}, error() {} }
  });
  await new Promise((resolve) => setTimeout(resolve, 10));
  hooks.get('onReceive.redkern-cdbg')({ destination: { node: debugNode }, msg: { payload: 'disabled' } });
  assert.equal(encoded, 0);
  assert.equal(runtime.buffer.size, 0);
  await runtime.close();
});

test('CDB-ACT-3 falls back to local debug state after the master lease expires', async (t) => {
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const { RED, hooks } = makeRED();
  let encoded = 0;
  const debugNode = { id: 'debug-1', type: 'debug', active: false };
  RED.nodes = {
    getFlows() { return { flows: [{ id: 'debug-1', type: 'debug', active: true, complete: 'payload' }] }; },
    getNode() { return debugNode; }
  };
  RED.util = {
    getMessageProperty(message, property) { return message[property]; },
    encodeObject(value) { encoded++; return value; }
  };
  const sharedClient = {
    status: 'ready',
    on() {},
    async get() { return 'lease'; },
    async pttl(key) { return key.endsWith(':viewers') ? 120000 : 60000; },
    async smembers() { return ['__none__']; },
    async eval(script) { return script === ACTIVE_READ_SCRIPT ? [60000, [], '1'] : 1; },
    async set() {},
    async del() {},
    pipeline() { return { eval() { return this; }, async exec() { return []; } }; }
  };
  const subscriberClient = new EventEmitter();
  subscriberClient.status = 'ready';
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker-a', instance: 'orders', encryptKey: null },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: { get(role) { return { client: role === 'shared' ? sharedClient : subscriberClient }; } },
    log: { info() {}, warn() {}, error() {} }
  });
  try {
    await new Promise((resolve) => setTimeout(resolve, 10));
    const event = { destination: { node: debugNode }, msg: { payload: 'message' } };
    hooks.get('onReceive.redkern-cdbg')(event);
    assert.equal(encoded, 0);
    now += 60001;
    hooks.get('onReceive.redkern-cdbg')(event);
    assert.equal(encoded, 1);
    assert.equal(runtime.buffer.size, 1);
    debugNode.active = true;
    RED.events.emit('flows:started', {
      config: { flows: [{ id: 'debug-1', type: 'debug', active: false, complete: 'payload' }] }
    });
    hooks.get('onReceive.redkern-cdbg')(event);
    assert.equal(encoded, 1);
    assert.equal(runtime.buffer.size, 1);
  } finally {
    await runtime.close();
  }
});

test('CDB-SRC-4 heartbeat counts only messages published in the last 60 seconds', async (t) => {
  let now = 120000;
  t.mock.method(Date, 'now', () => now);
  const { RED, hooks } = makeRED();
  const debugNode = { id: 'debug-1', type: 'debug', active: true };
  RED.nodes = {
    getFlows() { return { flows: [{ id: 'debug-1', type: 'debug', complete: 'payload' }] }; },
    getNode() { return debugNode; }
  };
  RED.util = {
    getMessageProperty(message, property) { return message[property]; },
    encodeObject(value) { return value; }
  };
  const heartbeats = [];
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  sharedClient.get = async () => 'lease';
  sharedClient.pttl = async () => 180000;
  sharedClient.smembers = async () => ['debug-1'];
  sharedClient.eval = async (script) => script === ACTIVE_READ_SCRIPT ? [60000, ['debug-1', 'activation'], '1'] : 1;
  sharedClient.set = async (_key, value) => { heartbeats.push(JSON.parse(value)); };
  sharedClient.del = async () => {};
  sharedClient.pipeline = () => ({
    eval() { return this; },
    async exec() { return [[null, 1]]; }
  });
  const subscriberClient = new EventEmitter();
  subscriberClient.status = 'ready';
  subscriberClient.subscribe = async () => {};
  const runtime = startWorker(RED, {
    config: { pod: 'worker-a', instance: 'orders', encryptKey: null },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: { get(role) { return { client: role === 'shared' ? sharedClient : subscriberClient }; } },
    log: { info() {}, warn() {}, error() {} }
  });
  try {
    await new Promise((resolve) => setTimeout(resolve, 10));
    hooks.get('onReceive.redkern-cdbg')({ destination: { node: debugNode }, msg: { payload: 'message' } });
    await new Promise((resolve) => setTimeout(resolve, 130));
    now += 59999;
    sharedClient.emit('ready');
    assert.equal(heartbeats.at(-1).published, 1);
    now++;
    sharedClient.emit('ready');
    assert.equal(heartbeats.at(-1).published, 0);
  } finally {
    await runtime.close();
  }
});

test('flow configuration is recovered when the plugin starts after flows are running', () => {
  const { RED } = makeRED();
  RED.nodes = { eachNode(callback) { callback({ id: 'debug-1', type: 'debug' }); } };
  assert.deepEqual(getFlowConfig(RED), [{ id: 'debug-1', type: 'debug' }]);
  RED.nodes.eachNode = () => { throw new TypeError("Cannot read properties of null (reading 'allNodes')"); };
  assert.equal(getFlowConfig(RED), null);
  RED.nodes.eachNode = () => { throw new Error('unexpected enumeration failure'); };
  assert.throws(() => getFlowConfig(RED), /unexpected enumeration failure/);
});

test('master does not replace existing active state before Node-RED has loaded flows', async () => {
  const { RED } = makeRED();
  RED.httpAdmin = {};
  RED.nodes = {
    eachNode() { throw new TypeError("Cannot read properties of null (reading 'allNodes')"); },
    getNode() { return { active: true }; }
  };
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  let activeWrites = 0;
  sharedClient.eval = async (script) => { if (script === ACTIVE_SCRIPT) activeWrites++; return 1; };
  sharedClient.set = async () => {};
  sharedClient.exists = async () => 0;
  sharedClient.scan = async () => ['0', []];
  const handles = new Map([
    ['shared', { client: sharedClient }],
    ['blocking', { client: { status: 'wait' } }]
  ]);
  const palette = {
    names: { permRead: 'redkern.cdbg.read' },
    createRouteRegistry() { return { add() {}, remove() {} }; }
  };
  const runtime = startMaster(RED, {
    config: { pod: 'master', instance: 'orders', softLimits: { softMaxNodes: 10, softMaxRate: 5000 } },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles,
    palette,
    log: { info() {}, warn() {}, error() {} }
  });
  try {
    sharedClient.emit('ready');
    await new Promise((resolve) => setTimeout(resolve, 120));
    assert.equal(activeWrites, 0);
    RED.events.emit('flows:started', { config: { flows: [{ id: 'debug-1', type: 'debug' }], rev: 'rev' } });
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(activeWrites, 1);
  } finally {
    await runtime.close({ cleanupRedis: false });
  }
});

test('unsupported debug IDs are reported without stopping valid nodes', async () => {
  const { RED } = makeRED();
  RED.httpAdmin = {};
  const flows = [{ id: '!__none__', type: 'debug' }, { id: 'good', type: 'debug' }];
  RED.nodes = { getFlows: () => ({ flows }), getNode: () => ({ active: true }) };
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  const commands = [];
  sharedClient.eval = async (...args) => { if (args[0] === ACTIVE_SCRIPT) commands.push(args); return 1; };
  sharedClient.set = async () => {};
  sharedClient.exists = async () => 1;
  const warnings = [];
  const runtime = startMaster(RED, {
    config: { pod: 'master', instance: 'orders', softLimits: { softMaxNodes: 10, softMaxRate: 5000 } },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: new Map([['shared', { client: sharedClient }], ['blocking', { client: { status: 'wait' } }]]),
    palette: { names: { permRead: 'redkern.cdbg.read' },
      createRouteRegistry() { return { add() {}, remove() {} }; } },
    log: { info() {}, warn(message) { warnings.push(message); }, error() {} }
  });
  try {
    await new Promise((resolve) => setTimeout(resolve, 230));
    assert.equal(warnings.filter((message) => message.includes('!__none__')).length, 1);
    assert.equal(commands.length, 1);
    assert.equal(commands[0][7], '1');
    assert.equal(commands[0][8], 'good');
    assert.match(commands[0][9], /^[0-9a-f-]+:1$/);
  } finally {
    await runtime.close({ cleanupRedis: false });
  }
});

test('master counts only active debug output during a viewer lease in a rolling minute', async () => {
  const { RED } = makeRED();
  RED.httpAdmin = {};
  const definition = { id: 'debug-1', type: 'debug', name: 'Inspect' };
  const node = { active: true };
  RED.nodes = { getFlows: () => ({ flows: [definition], rev: 'rev' }), getNode: () => node };
  const sharedClient = new EventEmitter();
  sharedClient.status = 'ready';
  sharedClient.eval = async () => 'lease';
  sharedClient.get = async () => 'lease';
  sharedClient.set = async () => {};
  sharedClient.exists = async () => 1;
  sharedClient.scan = async () => ['0', []];
  const routes = new Map();
  const palette = {
    names: { permRead: 'redkern.cdbg.read' },
    createRouteRegistry({ path, handler }) {
      const entries = new Map();
      routes.set(path, (response) => handler({}, response, entries));
      return { add(id, value) { entries.set(id, value); }, remove(id) { entries.delete(id); } };
    }
  };
  let time = 1000;
  const runtime = startMaster(RED, {
    config: { pod: 'master', instance: 'orders', heat: [100, 1000],
      softLimits: { softMaxNodes: 10, softMaxRate: 5000 } },
    keys: require('../../lib/keys.js').createKeys('orders'),
    handles: new Map([['shared', { client: sharedClient }], ['blocking', { client: { status: 'wait' } }]]),
    palette,
    log: { info() {}, warn() {}, error() {} },
    monotonicNow: () => time
  });
  let snapshot;
  const response = { json(value) { snapshot = value; } };
  const debug = (data) => RED.events.emit('comms', { topic: 'debug', data });
  try {
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.logsTruncated, false);
    assert.deepEqual(snapshot.logs, []);
    debug({ id: 'debug-1' });
    await routes.get('/viewers')(response);
    RED.events.emit('node-status', { id: 'debug-1', status: { text: 'running' } });
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.nodeStatuses[0].status.text, 'running');
    RED.events.emit('flows:stopping');
    RED.events.emit('node-status', { id: 'debug-1', status: { text: 'closing' } });
    RED.events.emit('flows:stopped');
    await routes.get('/snapshot')(response);
    assert.deepEqual(snapshot.nodeStatuses, []);
    debug({ id: 'debug-1', get msg() { throw new Error('payload must not be read'); } });
    debug({ id: 'debug-1', redkernCdbgPod: 'worker' });
    debug({ id: 'debug-1', level: 30 });
    debug({ id: 'debug-1', redkernCdbgKind: 'dropped' });
    debug({ id: 'other' });
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.debugNodes[0].messagesPerMinute, 2);
    assert.deepEqual(snapshot.heat, [100, 1000]);
    time += 59999;
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.debugNodes[0].messagesPerMinute, 2);
    time++;
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.debugNodes[0].messagesPerMinute, 0);
    await routes.get('/viewers')(response);
    debug({ id: 'debug-1' });
    node.active = false;
    RED.events.emit('flows:started', { config: { flows: [definition], rev: 'rev' } });
    node.active = true;
    RED.events.emit('flows:started', { config: { flows: [definition], rev: 'rev' } });
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.debugNodes[0].messagesPerMinute, 0);
    node.active = false;
    RED.events.emit('flows:started', { config: { flows: [definition], rev: 'rev' } });
    node.active = true;
    debug({ id: 'debug-1' });
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.debugNodes[0].messagesPerMinute, 1);
    node.active = false;
    await routes.get('/snapshot')(response);
    assert.deepEqual(snapshot.debugNodes, []);
    node.active = true;
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.debugNodes[0].messagesPerMinute, 0);
  } finally {
    await runtime.close({ cleanupRedis: false });
  }
});

test('master returns the newest bounded node logs and indicates snapshot truncation', async () => {
  const { RED } = makeRED();
  RED.httpAdmin = {};
  RED.nodes = { getFlows: () => ({ flows: [] }), getNode: () => null };
  const keys = require('../../lib/keys.js').createKeys('orders');
  const { encodeLogs } = require('../../lib/logs.js');
  const values = new Map();
  for (let pod = 0; pod < 6; pod++) {
    const name = `worker${pod}`;
    values.set(keys.pod(name), JSON.stringify({ at: Date.now() }));
    values.set(keys.logs(name), encodeLogs(Array.from({ length: 1000 }, (_, index) => ({
      id: 'node-1', level: 'warn', timestamp: pod * 1000 + index, text: 'message'
    })), null, 'lease'));
  }
  const client = new EventEmitter();
  client.status = 'ready';
  client.eval = async () => 'lease';
  client.get = async () => 'lease';
  client.set = async () => {};
  client.exists = async () => 1;
  client.scan = async (_cursor, _match, pattern) =>
    ['0', [...values.keys()].filter((name) => name.startsWith(pattern.slice(0, -1)))];
  client.mget = async (...names) => names.map((name) => values.get(name) || null);
  const routes = new Map();
  const palette = {
    names: { permRead: 'redkern.cdbg.read' },
    createRouteRegistry({ path, handler }) {
      const entries = new Map();
      routes.set(path, (response) => handler({}, response, entries));
      return { add(id, value) { entries.set(id, value); }, remove(id) { entries.delete(id); } };
    }
  };
  const runtime = startMaster(RED, {
    config: { pod: 'master', instance: 'orders', heat: [100, 1000],
      softLimits: { softMaxNodes: 10, softMaxRate: 5000 } },
    keys, handles: new Map([['shared', { client }], ['blocking', { client: { status: 'wait' } }]]),
    palette, log: { info() {}, warn() {}, error() {} }
  });
  let snapshot;
  const response = { json(value) { snapshot = value; } };
  try {
    await routes.get('/viewers')(response);
    await routes.get('/snapshot')(response);
    assert.equal(snapshot.logsTruncated, true);
    assert.equal(snapshot.logs.length, 5000);
    assert.equal(snapshot.logs[0].timestamp, 5999);
    assert.equal(snapshot.logs.at(-1).timestamp, 1000);
  } finally {
    await runtime.close({ cleanupRedis: false });
  }
});

test('CDB-CFG-0 plugin entry registers editor metadata but remains inert by default', () => {
  const { RED } = makeRED();
  const registered = [];
  RED.plugins = { registerPlugin(name, options) { registered.push({ name, options }); } };
  const result = require('../../plugin.js')(RED);
  assert.equal(registered[0].name, 'redkern-cluster-debug');
  assert.equal(result.state, 'disabled');
});

test('removing the plugin closes the runtime and reports cleanup failures', async (t) => {
  const runtimeModule = require('../../lib/runtime.js');
  const originalStart = runtimeModule.start;
  t.after(() => { runtimeModule.start = originalStart; });
  let calls = 0;
  runtimeModule.start = () => ({
    async close(options) {
      assert.equal(options.cleanupRedis, false);
      calls++;
      if (calls === 2) throw new Error('cleanup failed');
    }
  });
  const { RED, logs } = makeRED();
  let definition;
  RED.plugins = { registerPlugin(_name, options) { definition = options; } };
  require('../../plugin.js')(RED);

  await definition.onremove();
  assert.equal(calls, 1);
  await definition.onremove();
  assert.equal(calls, 2);
  assert.ok(logs.some(([level, message]) => level === 'error' && message.includes('CDBG_REMOVE_CLEANUP_FAILED: cleanup failed')));
});
