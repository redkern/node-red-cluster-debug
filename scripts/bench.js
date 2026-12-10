'use strict';

const { spawn } = require('node:child_process');
const { mkdtemp, mkdir, writeFile, rm } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const path = require('node:path');
const net = require('node:net');
const Redis = require('ioredis');
const { createKeys } = require('../lib/keys');

const root = path.resolve(__dirname, '..');
const nodeRed = require.resolve('node-red/red.js');
const rate = 1000;
const messages = 3000;
const payloadBytes = 1000;
const maxLossPercent = 5;

function median(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
}

function compare(baseline, enabled) {
  if (!baseline.length || !enabled.length ||
      [...baseline, ...enabled].some((value) => !Number.isFinite(value) || value <= 0)) {
    throw new TypeError('Benchmark throughput samples must be positive finite numbers');
  }
  const baselineRate = median(baseline);
  const enabledRate = median(enabled);
  const lossPercent = (baselineRate - enabledRate) / baselineRate * 100;
  return { baselineRate, enabledRate, lossPercent, passed: lossPercent <= maxLossPercent };
}

function validateRelayRecords(entries, expectedCount, expectedPod) {
  if (entries.length !== expectedCount) throw new Error('Benchmark relay record count does not match');
  for (let index = 0; index < entries.length; index++) {
    const fields = entries[index][1];
    const recordIndex = fields.indexOf('record');
    if (recordIndex < 0 || recordIndex % 2 !== 0 || recordIndex + 1 >= fields.length) {
      throw new Error(`Benchmark relay record ${index + 1} has invalid stream fields`);
    }
    let record;
    let payload;
    try {
      record = JSON.parse(fields[recordIndex + 1]);
      payload = JSON.parse(record.encoded);
    } catch (error) {
      throw new Error(`Benchmark relay record ${index + 1} is invalid`, { cause: error });
    }
    if (record.kind || record.nodeId !== 'debug1' || record.pod !== expectedPod ||
        payload.id !== 'debug1' || payload.topic !== String(index + 1) ||
        payload.msg !== 'x'.repeat(payloadBytes)) {
      throw new Error(`Benchmark relay record ${index + 1} is missing, duplicated, reordered, or corrupted`);
    }
  }
}

async function freePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return port;
}

async function until(description, condition, timeout = 60000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

function launch(command, args, options) {
  const child = spawn(command, args, { ...options, stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  child.stdout.on('data', (data) => { output += data; });
  child.stderr.on('data', (data) => { output += data; });
  child.on('error', (error) => { child.launchError = error; });
  child.output = () => output;
  return child;
}

async function stop(child) {
  if (!child || child.launchError || child.exitCode !== null || child.signalCode !== null) return;
  const exited = new Promise((resolve) => child.once('exit', resolve));
  child.kill('SIGTERM');
  await exited;
}

async function request(url, options = {}) {
  const response = await fetch(url, { ...options, signal: AbortSignal.timeout(60000) });
  if (!response.ok) throw new Error(`${options.method || 'GET'} ${url} returned ${response.status}`);
  return response;
}

async function benchmark() {
  const temp = await mkdtemp(path.join(tmpdir(), 'cluster-debug-bench-'));
  const children = [];
  let redis;
  try {
    const redisPort = await freePort();
    const masterPort = await freePort();
    const baselinePort = await freePort();
    const enabledPort = await freePort();
    const instance = `bench-${process.pid}-${Date.now()}`;
    const keys = createKeys(instance);
    const redisProcess = launch('redis-server', [
      '--bind', '127.0.0.1', '--port', String(redisPort), '--save', '', '--appendonly', 'no'
    ]);
    children.push(redisProcess);
    redis = new Redis({ host: '127.0.0.1', port: redisPort, lazyConnect: true, retryStrategy: null });
    redis.on('error', (error) => { if (redisProcess.exitCode !== null) console.error(error.message); });
    await until('Redis startup', async () => {
      if (redisProcess.launchError) throw redisProcess.launchError;
      try {
        if (redis.status === 'wait' || redis.status === 'end') await redis.connect();
        return await redis.ping() === 'PONG';
      } catch (error) {
        if (redisProcess.exitCode !== null) throw new Error(`Redis exited: ${redisProcess.output()}`, { cause: error });
        return false;
      }
    });

    const generator = `
      const count = msg.payload.count;
      const payload = "x".repeat(msg.payload.payloadBytes);
      const started = global.get("performance").now();
      let sent = 0;
      function tick() {
        const now = global.get("performance").now();
        while (sent < count && now - started >= sent) {
          const progress = { index: ++sent, count, started };
          node.send([{payload, topic: String(sent)}, {req: msg.req, res: msg.res, progress}]);
        }
        if (sent < count) setTimeout(tick, 1);
      }
      tick();
      return null;
    `;
    const finish = `
      let state = context.get("run");
      if (msg.progress.index === 1) state = { started: msg.progress.started, completed: 0 };
      if (!state || state.started !== msg.progress.started || msg.progress.index !== state.completed + 1) {
        throw new Error("Benchmark messages were lost or reordered");
      }
      state.completed++;
      context.set("run", state);
      if (state.completed !== msg.progress.count) return null;
      msg.payload = { completed: state.completed, elapsedMs: global.get("performance").now() - state.started };
      context.set("run", null);
      return msg;
    `;
    const flows = [
      { id: 'tab', type: 'tab', label: 'Benchmark' },
      { id: 'input', type: 'http in', z: 'tab', url: '/benchmark', method: 'post', wires: [['generate']] },
      { id: 'generate', type: 'function', z: 'tab', func: generator, outputs: 2, wires: [['debug1'], ['finish']] },
      { id: 'debug1', type: 'debug', z: 'tab', name: 'Benchmark', active: true, tosidebar: true, console: false, complete: 'payload', targetType: 'msg', wires: [] },
      { id: 'finish', type: 'function', z: 'tab', func: finish, outputs: 1, wires: [['response']] },
      { id: 'response', type: 'http response', z: 'tab', wires: [] }
    ];

    for (const [pod, port, enabled] of [
      ['master', masterPort, true], ['baseline', baselinePort, false], ['enabled', enabledPort, true]
    ]) {
      const userDir = path.join(temp, pod);
      await mkdir(userDir);
      await writeFile(path.join(userDir, 'flows.json'), JSON.stringify(flows));
      await writeFile(path.join(userDir, 'settings.js'), `
        module.exports = {
          uiHost: '127.0.0.1', uiPort: ${port}, userDir: ${JSON.stringify(userDir)},
          flowFile: 'flows.json', nodesDir: ${JSON.stringify(root)}, credentialSecret: false,
          functionGlobalContext: { performance: require('node:perf_hooks').performance },
          adminAuth: { type: 'credentials', users: [],
            tokens: async token => token === 'benchmark-admin' ? {username: 'benchmark', permissions: '*'} : null },
          logging: { console: { level: 'warn', metrics: false, audit: false } }
        };`);
      children.push(launch(process.execPath, [nodeRed, '--settings', path.join(userDir, 'settings.js'), '--userDir', userDir], {
        env: {
          ...process.env,
          REDKERN_CDBG_ENABLED: String(enabled),
          REDKERN_CDBG_ROLE: pod === 'master' ? 'master' : 'worker',
          REDKERN_CDBG_INSTANCE: instance,
          REDKERN_CDBG_REDIS_URL: `redis://127.0.0.1:${redisPort}`,
          REDKERN_CDBG_POD: pod,
          REDKERN_CDBG_ENCRYPT_KEY: ''
        }
      }));
    }

    const auth = { authorization: 'Bearer benchmark-admin' };
    const adminUrl = (port, route) => `http://127.0.0.1:${port}/${route}`;
    await until('Node-RED startup', async () => {
      for (const child of children.slice(1)) {
        if (child.launchError) throw child.launchError;
        if (child.exitCode !== null) throw new Error(`Node-RED exited: ${child.output()}`);
      }
      try {
        const results = await Promise.all([masterPort, baselinePort, enabledPort].map((port) =>
          fetch(adminUrl(port, 'debug/debug1/enable'), { method: 'POST', headers: auth })));
        for (const response of results) {
          if (!response.ok && response.status !== 404) throw new Error(`Node-RED readiness returned ${response.status}`);
        }
        return results.every((response) => response.ok) && (await redis.smembers(keys.active)).includes('debug1');
      } catch (error) {
        if (error.cause?.code === 'ECONNREFUSED' || error.cause?.code === 'ECONNRESET') return false;
        throw error;
      }
    });

    async function setActive(active) {
      const state = active ? 'enable' : 'disable';
      await Promise.all([masterPort, baselinePort, enabledPort].map((port) =>
        request(adminUrl(port, `debug/debug1/${state}`), { method: 'POST', headers: auth })));
      await until(`master debug ${state}`, async () => (await redis.smembers(keys.active)).includes('debug1') === active);
      await new Promise((resolve) => setTimeout(resolve, 1200));
    }

    async function trial(port, relayExpected) {
      await request(adminUrl(masterPort, 'redkern/cdbg/viewers'), {
        method: 'POST', headers: { ...auth, 'content-type': 'application/json' }, body: '{}'
      });
      await new Promise((resolve) => setTimeout(resolve, 1200));
      await redis.del(keys.events('debug1'));
      const response = await request(adminUrl(port, 'benchmark'), {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ count: messages, payloadBytes })
      });
      const result = await response.json();
      if (result.completed !== messages || !(result.elapsedMs > 0)) throw new Error(`Invalid benchmark result: ${JSON.stringify(result)}`);
      if (relayExpected) {
        await until('all benchmark records in Redis', async () => await redis.xlen(keys.events('debug1')) === messages, 15000);
        validateRelayRecords(await redis.xrange(keys.events('debug1'), '-', '+'), messages, 'enabled');
      } else if (await redis.exists(keys.events('debug1'))) {
        throw new Error('Disabled or baseline benchmark unexpectedly published debug records');
      }
      return messages / (result.elapsedMs / 1000);
    }

    async function measure(active) {
      await setActive(active);
      const baseline = [];
      const enabled = [];
      for (const order of [['baseline', 'enabled'], ['enabled', 'baseline'], ['baseline', 'enabled']]) {
        for (const name of order) {
          const value = await trial(name === 'baseline' ? baselinePort : enabledPort, active && name === 'enabled');
          (name === 'baseline' ? baseline : enabled).push(value);
        }
      }
      return { baseline, enabled, ...compare(baseline, enabled) };
    }

    const disabled = await measure(false);
    const active = await measure(true);
    const result = { rate, messages, payloadBytes, maxLossPercent, disabled, active };
    console.log(JSON.stringify(result, null, 2));
    if (active.baselineRate < rate * 0.98 || disabled.baselineRate < rate * 0.98) {
      throw new Error('Benchmark baseline could not sustain the 1000 msg/s offered load within 2% scheduling tolerance');
    }
    if (!active.passed) throw new Error(`CDB-BUD-6 active debug throughput loss exceeds ${maxLossPercent}%`);
  } catch (error) {
    for (const child of children) {
      const output = child.output();
      if (output) console.error(output);
    }
    throw error;
  } finally {
    redis?.disconnect();
    await Promise.all(children.map(stop));
    await rm(temp, { recursive: true, force: true });
  }
}

if (require.main === module) {
  benchmark().catch((error) => { console.error(error); process.exitCode = 1; });
}

module.exports = { compare, validateRelayRecords };
