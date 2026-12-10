'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { createHash } = require('node:crypto');
const { mkdtemp, mkdir, writeFile, rm } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const path = require('node:path');
const net = require('node:net');
const Redis = require('ioredis');
const { createKeys } = require('../../lib/keys');
const { clearUnviewedQueues, ACTIVE_SCRIPT } = require('../../lib/runtime');
const { FLUSH_SCRIPT } = require('../../lib/buffer');

const root = path.resolve(__dirname, '../..');
const nodeRed = require.resolve('node-red/red.js');

async function freePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return port;
}

async function until(fn, timeout = 20000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await fn()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error('Timed out waiting for integration test condition');
}

function launch(command, args, options) {
  const child = spawn(command, args, { ...options, stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  child.stdout.on('data', (data) => { output += data; });
  child.stderr.on('data', (data) => { output += data; });
  child.getOutput = () => output;
  return child;
}

async function stop(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  const exited = new Promise((resolve) => child.once('exit', resolve));
  child.kill('SIGTERM');
  await exited;
}

async function runCluster(encrypted) {
  const temp = await mkdtemp(path.join(tmpdir(), 'cluster-debug-'));
  const processes = [];
  let redis;
  try {
    const redisPort = await freePort();
    const masterPort = await freePort();
    const workerPorts = [await freePort(), await freePort(), await freePort()];
    const disabledPort = await freePort();
    const noAuthPort = await freePort();
    const instance = `test-${process.pid}-${Date.now()}`;
    const keys = createKeys(instance);
    const readActive = async () => (await redis.smembers(keys.active))
      .filter((id) => id !== '__none__')
      .map((id) => id === '!__none__' ? '__none__' : id);
    const redisProcess = launch('redis-server', [
      '--bind', '127.0.0.1', '--port', String(redisPort), '--save', '', '--appendonly', 'no'
    ]);
    processes.push(redisProcess);
    redis = new Redis({ host: '127.0.0.1', port: redisPort, lazyConnect: true, retryStrategy: null });
    let redisError;
    redis.on('error', (error) => { redisError = error; });
    await until(async () => {
      try {
        if (redis.status === 'wait' || redis.status === 'end') await redis.connect();
        return await redis.ping() === 'PONG';
      } catch (error) {
        redisError = error;
        if (redisProcess.exitCode !== null) throw redisError;
        return false;
      }
    });

    const raceStream = keys.events('viewer-race');
    await redis.xadd(raceStream, '*', 'record', 'message');
    await redis.pexpire(raceStream, 300000);
    const reopeningClient = {
      exists: (...args) => redis.exists(...args),
      async scan(...args) {
        const result = await redis.scan(...args);
        await redis.set(keys.viewers, 'reopened', 'EX', 30);
        return result;
      },
      eval: (...args) => redis.eval(...args)
    };
    assert.equal(await clearUnviewedQueues(reopeningClient, keys), false);
    assert.equal(await redis.exists(raceStream), 1);
    await redis.del(keys.viewers);
    assert.equal(await clearUnviewedQueues(redis, keys), true);
    assert.equal(await redis.exists(raceStream), 0);
    await redis.set(keys.viewers, 'new-lease', 'EX', 30);
    const setActive = (...args) => redis.eval(ACTIVE_SCRIPT, 4,
      keys.active, keys.activeVersion, keys.activeChanged, keys.activeTokens, keys.base, ...args);
    await setActive('1', 'viewer-race', 'old-activation');
    await setActive('0');
    await setActive('1', 'viewer-race', 'new-activation');
    assert.equal(await redis.eval(FLUSH_SCRIPT, 4, raceStream, keys.active, keys.viewers, keys.activeTokens,
      'viewer-race', '1', 'old-lease', 'new-activation', String(Date.now()), '{}'), 0);
    assert.equal(await redis.eval(FLUSH_SCRIPT, 4, raceStream, keys.active, keys.viewers, keys.activeTokens,
      'viewer-race', '1', 'new-lease', 'old-activation', String(Date.now()), '{}'), 0);
    assert.equal(await redis.exists(raceStream), 0);
    assert.equal(await redis.eval(FLUSH_SCRIPT, 4, raceStream, keys.active, keys.viewers, keys.activeTokens,
      'viewer-race', '1', 'new-lease', 'new-activation', String(Date.now()), '{}'), 1);
    await redis.del(raceStream, keys.active, keys.activeTokens, keys.activeVersion, keys.viewers);

    const groupDebugIds = Array.from({ length: 8 }, (_, index) => index === 0 ? '__none__' : `debug${index + 1}`);
    const flows = [
      { id: 'tab1', type: 'tab', label: 'Integration', disabled: false },
      { id: 'httpin1', type: 'http in', z: 'tab1', name: '', url: '/test-debug', method: 'post', upload: false, swaggerDoc: '', wires: [['generate1']] },
      { id: 'generate1', type: 'function', z: 'tab1', name: '', func: 'if (msg.payload.selfStatus) msg.status = {source: {id: "__none__"}}; if (msg.payload.rateTest) { for (let i = 0; i < 100; i++) setTimeout(() => node.send([{payload: {marker: msg.payload.marker, sequence: i}}, null]), i * 10); return [null, msg]; } if (Number.isInteger(msg.payload.count)) { for (let i = 0; i < msg.payload.count; i++) node.send([{payload: {marker: msg.payload.marker, sequence: i}}, null]); return [null, msg]; } return [msg, msg];', outputs: 2, noerr: 0, initialize: '', finalize: '', libs: [], wires: [['__none__'], ['response1']] },
      { id: '__none__', type: 'debug', z: 'tab1', name: 'Integration debug', active: true, tosidebar: true, console: false, tostatus: false, complete: 'payload', targetType: 'msg', wires: [] },
      { id: 'httpgroups', type: 'http in', z: 'tab1', url: '/test-groups', method: 'post', wires: [['generategroups']] },
      { id: 'generategroups', type: 'function', z: 'tab1', func: 'return [msg, msg];', outputs: 2, wires: [groupDebugIds, ['response1']] },
      { id: 'httpremove', type: 'http in', z: 'tab1', url: '/test-remove-plugin', method: 'post', wires: [['removeplugin']] },
      { id: 'removeplugin', type: 'function', z: 'tab1', func: 'global.get("removeTestPlugin")(); msg.payload = "removed"; return msg;', outputs: 1, wires: [['response1']] },
      { id: 'httpreload', type: 'http in', z: 'tab1', url: '/test-reload-plugin', method: 'post', wires: [['reloadplugin']] },
      { id: 'reloadplugin', type: 'function', z: 'tab1', func: 'global.get("reloadTestPlugin")(); msg.payload = "reloaded"; return msg;', outputs: 1, wires: [['response1']] },
      { id: 'httpstatus', type: 'http in', z: 'tab1', url: '/test-status', method: 'post', wires: [['status.legacy']] },
      { id: 'status.legacy', type: 'function', z: 'tab1', func: 'for (const status of msg.payload.statuses) node.status(status); return msg;', outputs: 1, wires: [['response1']] },
      { id: 'httplog', type: 'http in', z: 'tab1', url: '/test-log', method: 'post', wires: [['logs1']] },
      { id: 'logs1', type: 'function', z: 'tab1', func: 'if (msg.payload.warn) node.warn(msg.payload.warn); if (msg.payload.error) node.error(msg.payload.error); if (msg.payload.caught) node.error(msg.payload.caught, msg); return msg;', outputs: 1, wires: [['response1']] },
      { id: 'catchlog', type: 'catch', z: 'tab1', scope: ['logs1'], uncaught: false, wires: [[]] },
      ...Array.from({ length: 7 }, (_, index) => ({
        id: `debug${index + 2}`, type: 'debug', z: 'tab1', name: `Group ${index + 2}`, active: true,
        tosidebar: true, console: false, tostatus: false, complete: 'payload', targetType: 'msg', wires: []
      })),
      { id: 'response1', type: 'http response', z: 'tab1', name: '', statusCode: '', headers: {}, wires: [] }
    ];
    const utilPath = require.resolve('@node-red/util');
    const registryPluginsPath = require.resolve('@node-red/registry/lib/plugins');
    const registryPath = require.resolve('@node-red/registry/lib/registry');
    const registryUtilPath = require.resolve('@node-red/registry/lib/util');
    const pods = [['master', masterPort], ...workerPorts.map((port, index) => [`worker${index + 1}`, port])];
    function launchPod(pod, userDir) {
      return launch(process.execPath, [nodeRed, '--settings', path.join(userDir, 'settings.js'), '--userDir', userDir], {
        env: {
          ...process.env,
          REDKERN_CDBG_ENABLED: pod === 'disabled' ? 'false' : 'true',
          REDKERN_CDBG_ROLE: pod === 'master' || pod === 'noauth' ? 'master' : 'worker',
          REDKERN_CDBG_INSTANCE: instance,
          REDKERN_CDBG_REDIS_URL: `redis://127.0.0.1:${redisPort}`,
          REDKERN_CDBG_POD: pod,
          REDKERN_CDBG_ENCRYPT_KEY: encrypted ? '11'.repeat(32) : '',
          REDKERN_CDBG_SOFT_MAX_NODES: '8',
          REDKERN_CDBG_SOFT_MAX_RATE: '16'
        }
      });
    }
    for (const [pod, port] of [...pods, ['disabled', disabledPort], ['noauth', noAuthPort]]) {
      const userDir = path.join(temp, pod);
      await mkdir(userDir);
      const podFlows = pod === 'worker3'
        ? flows.map((flow) => flow.id === 'tab1' ? { ...flow, label: 'Older revision' } : flow)
        : flows;
      await writeFile(path.join(userDir, 'flows.json'), JSON.stringify(podFlows));
      const settings = `
        const events = require(${JSON.stringify(utilPath)}).events;
        let removedPlugin;
        events.on('comms', (event) => {
          if (event.topic === 'debug') console.log('TEST_DEBUG ' + JSON.stringify(event.data));
        });
        module.exports = {
          uiHost: '127.0.0.1',
          uiPort: ${port},
          userDir: ${JSON.stringify(userDir)},
          flowFile: 'flows.json',
          nodesDir: ${JSON.stringify(root)},
          credentialSecret: false,
          functionGlobalContext: {
            removeTestPlugin: () => {
              const registry = require(${JSON.stringify(registryPluginsPath)});
              const plugin = registry.getPlugin('redkern-cluster-debug');
              if (!plugin) throw new Error('test plugin is not registered');
              const module = require(${JSON.stringify(registryPath)}).getModule(plugin.module);
              removedPlugin = Object.values(module.plugins).find((entry) => entry.file === ${JSON.stringify(path.join(root, 'plugin.js'))});
              if (!removedPlugin) throw new Error('test plugin metadata is unavailable');
              registry.removeModule(plugin.module);
            },
            reloadTestPlugin: () => {
              if (!removedPlugin) throw new Error('test plugin was not removed');
              const red = require(${JSON.stringify(registryUtilPath)}).createNodeApi(removedPlugin);
              require(removedPlugin.file)(red);
            }
          },
          ${pod === 'noauth' ? '' : `adminAuth: {
            type: 'credentials',
            users: [],
            tokens: async (token) => {
              if (token === 'test-admin') return { username: 'admin', permissions: '*' };
              if (token === 'test-denied') return { username: 'restricted', permissions: 'debug.write' };
              if (token === 'test-reader') return { username: 'reader', permissions: 'redkern.cdbg.read' };
              return null;
            }
          },`}
          logging: { console: { level: 'info', metrics: false, audit: false } }
        };
      `;
      const settingsFile = path.join(userDir, 'settings.js');
      await writeFile(settingsFile, settings);
      processes.push(launchPod(pod, userDir));
    }

    const [, master, ...workers] = processes;
    await until(async () => (await readActive()).includes('__none__') &&
      (await Promise.all(pods.map(([pod]) => redis.exists(keys.pod(pod))))).every(Boolean), 60000);
    assert.match(master.getOutput(), /CDBG_AUTO_OFF_UNAVAILABLE/);
    assert.equal(await redis.sismember(keys.active, '!__none__'), 1);
    assert.equal(await redis.sismember(keys.active, '__none__'), 0);
    const disabledWorker = workers[3];
    await until(() => disabledWorker.getOutput().includes('CDBG_DISABLED'));
    const disabledConfigId = createHash('sha256').update(`${instance}:worker:disabled`).digest('hex').slice(0, 8);
    assert.doesNotMatch(await redis.client('LIST'), new RegExp(`redkern-cdbg-\\w+-${disabledConfigId}-`));
    assert.equal(await redis.exists(keys.pod('disabled')), 0);
    const noAuthMaster = workers[4];
    await until(() => noAuthMaster.getOutput().includes('CDBG_ADMIN_AUTH_REQUIRED'));
    const noAuthConfigId = createHash('sha256').update(`${instance}:master:noauth`).digest('hex').slice(0, 8);
    assert.doesNotMatch(await redis.client('LIST'), new RegExp(`redkern-cdbg-\\w+-${noAuthConfigId}-`));
    assert.equal(await redis.exists(keys.pod('noauth')), 0);
    await until(async () => {
      try {
        return (await fetch(`http://127.0.0.1:${noAuthPort}/redkern/cdbg/snapshot`)).status === 404;
      } catch {
        if (noAuthMaster.exitCode !== null) throw new Error('Master without adminAuth exited before becoming ready');
        return false;
      }
    });
    await until(async () => {
      const heartbeats = await Promise.all(pods.map(async ([pod]) => JSON.parse(await redis.get(keys.pod(pod)))));
      return heartbeats[0].flowRev &&
        heartbeats.slice(1, 3).every((heartbeat) => heartbeat.flowRev === heartbeats[0].flowRev) &&
        heartbeats[3].flowRev && heartbeats[3].flowRev !== heartbeats[0].flowRev;
    }, 15000);
    const snapshotUrl = `http://127.0.0.1:${masterPort}/redkern/cdbg/snapshot`;
    for (const [locale, label] of [['en-US', 'CLUSTER'], ['uk', 'КЛАСТЕР']]) {
      const catalogResponse = await fetch(`http://127.0.0.1:${masterPort}/plugins/messages?lng=${locale}`, {
        headers: { authorization: 'Bearer test-admin' }
      });
      assert.equal(catalogResponse.status, 200);
      const catalogs = await catalogResponse.json();
      assert.equal(catalogs['@redkern/node-red-cluster-debug/redkern-cluster-debug'].sidebar.label, label);
    }
    const unauthorized = await fetch(snapshotUrl);
    assert.equal(unauthorized.status, 401);
    const forbidden = await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-denied' } });
    assert.equal(forbidden.status, 401);
    const snapshotResponse = await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } });
    assert.equal(snapshotResponse.status, 200);
    const snapshot = await snapshotResponse.json();
    assert.equal(snapshot.logsTruncated, false);
    assert.deepEqual(snapshot.logs, []);
    assert.equal(snapshot.softLimit.active, false);
    assert.deepEqual(snapshot.pods.map((pod) => pod.pod), ['master', 'worker1', 'worker2', 'worker3']);
    assert.equal(snapshot.masterPod, 'master');
    assert.deepEqual(snapshot.heat, [100, 1000]);
    assert.deepEqual(snapshot.debugNodes.map((node) => node.id), groupDebugIds);
    assert.ok(snapshot.debugNodes.every((node) => node.activation));
    assert.ok(snapshot.pods.slice(0, 3).every((pod) => pod.flowRev === snapshot.flowRev && !pod.flowsDiffer));
    assert.equal(snapshot.pods[3].flowsDiffer, true);
    const preViewerStatus = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-status`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ statuses: [{ fill: 'red', shape: 'dot', text: 'not-viewed' }] })
    });
    assert.equal(preViewerStatus.status, 200);
    const preViewerLog = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-log`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ warn: 'not-viewed-log' })
    });
    assert.equal(preViewerLog.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    assert.equal(await redis.exists(keys.status('worker1')), 0);
    const viewerResponse = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin' },
      body: '{}'
    });
    assert.equal(viewerResponse.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1500));
    for (const [port, statuses] of [
      [masterPort, [{ fill: 'green', shape: 'dot', text: 'master-ready' }]],
      [workerPorts[0], [
        { fill: 'yellow', shape: 'ring', text: 'first' },
        { fill: 'red', shape: 'dot', text: 'token=private-status' }
      ]]
    ]) {
      const result = await fetch(`http://127.0.0.1:${port}/test-status`, {
        method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ statuses })
      });
      assert.equal(result.status, 200);
    }
    let statusSnapshot;
    await until(async () => {
      statusSnapshot = await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).json();
      return statusSnapshot.nodeStatuses.some((entry) => entry.id === 'status.legacy' && entry.pod === 'worker1' &&
        entry.status.text === 'token=[REDACTED]');
    }, 5000);
    assert.ok(statusSnapshot.nodeStatuses.some((entry) => entry.id === 'status.legacy' && entry.pod === 'master' &&
      entry.status.text === 'master-ready'));
    const readerStatus = await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-reader' } });
    assert.equal(readerStatus.status, 200);
    assert.ok((await readerStatus.json()).nodeStatuses.some((entry) => entry.pod === 'worker1' && entry.id === 'status.legacy'));
    const statusRecord = await redis.get(keys.status('worker1'));
    assert.doesNotMatch(statusRecord, /private-status/);
    if (encrypted) assert.doesNotMatch(statusRecord, /REDACTED/);
    assert.ok(await redis.pttl(keys.status('worker1')) > 0);
    for (const [port, payload] of [
      [masterPort, { error: 'local-error', caught: 'master caught token=private-master' }],
      [workerPorts[0], { warn: 'token=private-log', caught: 'worker caught token=private-worker' }]
    ]) {
      const result = await fetch(`http://127.0.0.1:${port}/test-log`, {
        method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(payload)
      });
      assert.equal(result.status, 200);
    }
    let logSnapshot;
    await until(async () => {
      logSnapshot = await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).json();
      return logSnapshot.logs.some((entry) => entry.id === 'logs1' && entry.pod === 'worker1' &&
        entry.text === 'token=[REDACTED]');
    }, 5000);
    assert.ok(logSnapshot.logs.some((entry) => entry.id === 'logs1' && entry.pod === 'master' &&
      entry.level === 'error' && entry.text === 'local-error'));
    for (const [pod, text] of [
      ['master', 'master caught token=[REDACTED]'],
      ['worker1', 'worker caught token=[REDACTED]']
    ]) {
      assert.equal(logSnapshot.logs.filter((entry) =>
       entry.id === 'logs1' && entry.pod === pod && entry.level === 'error' && entry.text === text
      ).length, 1);
    }
    assert.equal(logSnapshot.logs.some((entry) => entry.text === 'not-viewed-log'), false);
    const logRecord = await redis.get(keys.logs('worker1'));
    assert.doesNotMatch(logRecord, /private-(?:log|master|worker)/);
    if (encrypted) assert.doesNotMatch(logRecord, /REDACTED/);
    assert.ok(await redis.pttl(keys.logs('worker1')) > 0);
    const oldLease = await redis.get(keys.viewers);
    const sameViewer = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST', headers: { authorization: 'Bearer test-admin', 'content-type': 'application/json' }, body: '{}'
    });
    assert.equal(sameViewer.status, 200);
    assert.equal(await redis.get(keys.viewers), oldLease);
    assert.ok((await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } }))
      .json()).nodeStatuses.some((entry) => entry.id === 'status.legacy' && entry.pod === 'worker1'));
    await redis.del(keys.viewers);
    const renewedViewer = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST', headers: { authorization: 'Bearer test-admin', 'content-type': 'application/json' }, body: '{}'
    });
    assert.equal(renewedViewer.status, 200);
    assert.notEqual(await redis.get(keys.viewers), oldLease);
    const newLease = await redis.get(keys.viewers);
    const activation = snapshot.debugNodes.find((node) => node.id === '__none__').activation;
    for (const [lease, token, pod] of [
      [oldLease, activation, 'old-lease-marker'],
      [newLease, 'old-activation', 'old-activation-marker'],
      [newLease, activation, 'new-lease-marker']
    ]) {
      await redis.xadd(keys.events('__none__'), '*', 'record',
        JSON.stringify({ kind: 'dropped', nodeId: '__none__', pod, count: 1, lease, activation: token, timestamp: Date.now() }));
    }
    await until(() => master.getOutput().includes('new-lease-marker'));
    assert.doesNotMatch(master.getOutput(), /old-lease-marker/);
    assert.doesNotMatch(master.getOutput(), /old-activation-marker/);
    await redis.del(keys.events('__none__'));
    for (const wait of [0, 2500]) {
      if (wait) await new Promise((resolve) => setTimeout(resolve, wait));
      const afterLeaseChange = await (await fetch(snapshotUrl, {
        headers: { authorization: 'Bearer test-admin' }
      })).json();
      assert.equal(afterLeaseChange.nodeStatuses.some((entry) => entry.id === 'status.legacy'), false);
      assert.equal(afterLeaseChange.logs.some((entry) => entry.id === 'logs1'), false);
    }
    const newStatus = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-status`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ statuses: [{ text: 'new-lease' }] })
    });
    assert.equal(newStatus.status, 200);
    await until(async () => (await (await fetch(snapshotUrl, {
      headers: { authorization: 'Bearer test-admin' }
    })).json()).nodeStatuses.some((entry) => entry.pod === 'worker1' && entry.status.text === 'new-lease'), 5000);
    const masterLocal = await fetch(`http://127.0.0.1:${masterPort}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'master-local-only' })
    });
    assert.equal(masterLocal.status, 200);
    await until(() => master.getOutput().includes('master-local-only'));
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal((master.getOutput().match(/master-local-only/g) || []).length, 1);
    assert.equal(await redis.exists(keys.events('__none__')), 0);

    for (const [port, marker] of [[masterPort, 'group-local'], [workerPorts[0], 'group-remote']]) {
      const grouped = await fetch(`http://127.0.0.1:${port}/test-groups`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ marker })
      });
      assert.equal(grouped.status, 200);
      await until(() => (master.getOutput().match(new RegExp(marker, 'g')) || []).length === 8);
      const messages = master.getOutput().split('\n')
        .filter((line) => line.startsWith('TEST_DEBUG ') && line.includes(marker))
        .map((line) => JSON.parse(line.slice('TEST_DEBUG '.length)));
      assert.deepEqual(new Set(messages.map((message) => message.id)),
        new Set(groupDebugIds));
      if (port === masterPort) assert.ok(messages.every((message) => !message.redkernCdbgPod));
      else assert.ok(messages.every((message) => message.redkernCdbgPod === 'worker1'));
    }
    const rateSnapshot = await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).json();
    assert.deepEqual(rateSnapshot.debugNodes.map((node) => node.messagesPerMinute), [3, 2, 2, 2, 2, 2, 2, 2]);
    assert.deepEqual(rateSnapshot.softLimit, {
      active: true, nodes: 8, rate: 17, nodeLimit: 8, rateLimit: 16,
      noisiest: ['__none__', 'debug2', 'debug3']
    });

    const nodeIds = rateSnapshot.debugNodes.map((node) => node.id);
    for (const id of nodeIds) assert.equal(await redis.exists(keys.events(id)), 1);
    const forbiddenBulk = await fetch(`http://127.0.0.1:${masterPort}/debug/disable`, {
      method: 'POST',
      headers: { authorization: 'Bearer test-reader', 'content-type': 'application/json' },
      body: JSON.stringify({ nodes: nodeIds })
    });
    assert.equal(forbiddenBulk.status, 401);
    const activeAfterDenied = await readActive();
    assert.ok(nodeIds.every((id) => activeAfterDenied.includes(id)));
    const disabledLogCount = (master.getOutput().match(/CDBG_NODE_DISABLED/g) || []).length;
    const bulkDisable = await fetch(`http://127.0.0.1:${masterPort}/debug/disable`, {
      method: 'POST',
      headers: { authorization: 'Bearer test-admin', 'content-type': 'application/json' },
      body: JSON.stringify({ nodes: nodeIds })
    });
    assert.equal(bulkDisable.status, 201);
    await until(async () => !(await readActive()).some((id) => nodeIds.includes(id)), 1000);
    assert.equal(await redis.sismember(keys.active, '__none__'), 1);
    assert.equal(await redis.sismember(keys.active, '!__none__'), 0);
    for (const id of nodeIds) assert.equal(await redis.exists(keys.events(id)), 0);
    await until(() => (master.getOutput().match(/CDBG_NODE_DISABLED/g) || []).length >= disabledLogCount + 8, 1000);
    assert.equal((master.getOutput().match(/CDBG_NODE_DISABLED/g) || []).length - disabledLogCount, 8);
    const bulkEnable = await fetch(`http://127.0.0.1:${masterPort}/debug/enable`, {
      method: 'POST',
      headers: { authorization: 'Bearer test-admin', 'content-type': 'application/json' },
      body: JSON.stringify({ nodes: nodeIds })
    });
    assert.equal(bulkEnable.status, 200);
    await until(async () => {
      const active = await readActive();
      return nodeIds.every((id) => active.includes(id));
    });
    await new Promise((resolve) => setTimeout(resolve, 1200));

    const response = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'cluster-smoke', password: 'not-for-editor' })
    });
    assert.equal(response.status, 200);
    await until(() => master.getOutput().includes('cluster-smoke'));
    assert.match(master.getOutput(), /Integration debug · worker1/);
    assert.doesNotMatch(master.getOutput(), /not-for-editor/);
    assert.ok(workers.every((worker) => worker.exitCode === null));

    const streams = await redis.xrange(keys.events('__none__'), '-', '+');
    assert.ok(streams.length > 0);
    assert.doesNotMatch(JSON.stringify(streams), /not-for-editor/);
    if (encrypted) {
      assert.doesNotMatch(JSON.stringify(streams), /cluster-smoke/);
    } else {
      assert.match(JSON.stringify(streams), /cluster-smoke/);
    }
    const pluginKeys = await redis.keys(`${keys.base}:*`);
    assert.ok(pluginKeys.length > 0);
    for (const key of pluginKeys) assert.ok(await redis.pttl(key) > 0, `${key} must have a TTL`);

    const started = Date.now();
    const requests = workerPorts.map((port, index) => fetch(`http://127.0.0.1:${port}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ count: 1000, marker: `bulk-${index + 1}` })
    }));
    await until(() => [1, 2, 3].every((index) => master.getOutput().includes(`bulk-${index}`)), 2000);
    assert.ok(Date.now() - started <= 2000);
    const bulkResponses = await Promise.all(requests);
    assert.ok(bulkResponses.every((result) => result.status === 200));
    await until(() => [1, 2, 3].every((index) =>
      (master.getOutput().match(new RegExp(`bulk-${index}`, 'g')) || []).length === 1000), 30000);
    assert.match(master.getOutput(), /Integration debug \(flows differ\) · worker3/);
    const events = master.getOutput().split('\n')
      .filter((line) => line.startsWith('TEST_DEBUG ') && line.includes('bulk-'))
      .map((line) => JSON.parse(line.slice('TEST_DEBUG '.length)))
      .map((event) => ({ name: event.name, payload: JSON.parse(event.msg) }));
    for (let index = 1; index <= 3; index++) {
      const received = events.filter((event) => event.payload.marker === `bulk-${index}`);
      assert.equal(received.length, 1000);
      assert.ok(received.every((event) => event.name.endsWith(` · worker${index}`)));
      assert.deepEqual(new Set(received.map((event) => event.payload.sequence)),
        new Set(Array.from({ length: 1000 }, (_, sequence) => sequence)));
    }

    const disabledAt = Date.now();
    const disabled = await fetch(`http://127.0.0.1:${masterPort}/debug/__none__/disable`, {
      method: 'POST', headers: { authorization: 'Bearer test-admin' }
    });
    assert.equal(disabled.status, 201);
    await until(async () => !(await readActive()).includes('__none__'), 1000);
    const disabledSnapshot = await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).json();
    assert.ok(disabledSnapshot.debugNodes.every((node) => node.id !== '__none__'));
    assert.ok(Date.now() - disabledAt <= 1000);
    assert.equal(await redis.exists(keys.events('__none__')), 0);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    const muted = await Promise.all(workerPorts.map((port) => fetch(`http://127.0.0.1:${port}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'must-not-relay' })
    })));
    assert.ok(muted.every((result) => result.status === 200));
    await new Promise((resolve) => setTimeout(resolve, 1200));
    assert.doesNotMatch(master.getOutput(), /must-not-relay/);
    assert.equal(await redis.exists(keys.events('__none__')), 0);

    const enabled = await fetch(`http://127.0.0.1:${masterPort}/debug/__none__/enable`, {
      method: 'POST', headers: { authorization: 'Bearer test-admin' }
    });
    assert.equal(enabled.status, 200);
    await until(async () => (await readActive()).includes('__none__'));
    const enabledSnapshot = await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).json();
    assert.notEqual(enabledSnapshot.debugNodes.find((node) => node.id === '__none__').activation,
      snapshot.debugNodes.find((node) => node.id === '__none__').activation);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    const resumed = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'relay-resumed' })
    });
    assert.equal(resumed.status, 200);
    await until(() => master.getOutput().includes('relay-resumed'));

    const selfStatus = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ selfStatus: true, marker: 'self-status-must-not-relay' })
    });
    assert.equal(selfStatus.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    assert.doesNotMatch(workers[0].getOutput(), /self-status-must-not-relay/);
    assert.doesNotMatch(master.getOutput(), /self-status-must-not-relay/);

    await redis.pexpire(keys.viewers, 1);
    await until(async () => !(await redis.exists(keys.events('__none__'))), 5000);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    const noViewer = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'no-viewer' })
    });
    assert.equal(noViewer.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    assert.equal(await redis.exists(keys.events('__none__')), 0);
    assert.doesNotMatch(master.getOutput(), /no-viewer/);

    const viewerBeforeOutage = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin' },
      body: '{}'
    });
    assert.equal(viewerBeforeOutage.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    await stop(redisProcess);
    redis.disconnect();
    const outageStarted = Date.now();
    const duringOutage = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'during-outage' })
    });
    assert.equal(duringOutage.status, 200);
    assert.ok(Date.now() - outageStarted < 1000, 'Redis outage must not block the flow');
    const overflow = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ count: 10020, marker: 'outage-overflow' })
    });
    assert.equal(overflow.status, 200);
    await until(() => (workers[0].getOutput().match(/outage-overflow/g) || []).length === 10020, 20000);

    const restartedRedis = launch('redis-server', [
      '--bind', '127.0.0.1', '--port', String(redisPort), '--save', '', '--appendonly', 'no'
    ]);
    processes.push(restartedRedis);
    redis = new Redis({ host: '127.0.0.1', port: redisPort, lazyConnect: true, retryStrategy: null });
    redis.on('error', (error) => { redisError = error; });
    await until(async () => {
      try {
        if (redis.status === 'wait' || redis.status === 'end') await redis.connect();
        return await redis.ping() === 'PONG';
      } catch (error) {
        redisError = error;
        if (restartedRedis.exitCode !== null) throw redisError;
        return false;
      }
    });
    await redis.set(keys.viewers, 'test-reconnecting-viewer', 'EX', 30);
    await until(async () => (await readActive()).includes('__none__'), 5000);
    const reconnectedViewer = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin' },
      body: '{}'
    });
    assert.equal(reconnectedViewer.status, 200);
    await until(async () => (await redis.exists(keys.pod('worker1'))) === 1, 20000);
    await new Promise((resolve) => setTimeout(resolve, 1500));
    assert.doesNotMatch(master.getOutput(), /21 messages from pod worker1 not delivered/);
    const recovered = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'redis-recovered' })
    });
    assert.equal(recovered.status, 200);
    await until(() => master.getOutput().includes('redis-recovered'), 20000);

    async function deployDebugState(active) {
      const headers = {
        authorization: 'Bearer test-admin',
        'content-type': 'application/json',
        'Node-RED-API-Version': 'v2'
      };
      const current = await fetch(`http://127.0.0.1:${masterPort}/flows`, { headers });
      assert.equal(current.status, 200);
      const deployment = await current.json();
      deployment.flows = deployment.flows.map((flow) => flow.id === '__none__' ? { ...flow, active } : flow);
      const result = await fetch(`http://127.0.0.1:${masterPort}/flows`, {
        method: 'POST', headers, body: JSON.stringify(deployment)
      });
      assert.equal(result.status, 200);
      await until(async () => (await readActive()).includes('__none__') === active, 5000);
    }

    await deployDebugState(false);
    assert.equal(await redis.exists(keys.events('__none__')), 0);
    await deployDebugState(true);
    const viewerAfterDeploy = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin' },
      body: '{}'
    });
    assert.equal(viewerAfterDeploy.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    const afterDeploy = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'deploy-recovered' })
    });
    assert.equal(afterDeploy.status, 200);
    await until(() => master.getOutput().includes('deploy-recovered'), 20000);

    const sustained = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ rateTest: true, marker: 'sustained-100' })
    });
    assert.equal(sustained.status, 200);
    await until(() => (master.getOutput().match(/sustained-100/g) || []).length === 100, 5000);
    const sustainedEvents = master.getOutput().split('\n')
      .filter((line) => line.startsWith('TEST_DEBUG ') && line.includes('sustained-100'))
      .map((line) => JSON.parse(JSON.parse(line.slice('TEST_DEBUG '.length)).msg));
    assert.equal(sustainedEvents.length, 100);
    assert.deepEqual(new Set(sustainedEvents.map((event) => event.sequence)),
      new Set(Array.from({ length: 100 }, (_, sequence) => sequence)));

    const rateTest = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ rateTest: true, marker: 'disable-under-load' })
    });
    assert.equal(rateTest.status, 200);
    await until(() => master.getOutput().includes('disable-under-load'));
    const disabledUnderLoad = await fetch(`http://127.0.0.1:${masterPort}/debug/__none__/disable`, {
      method: 'POST', headers: { authorization: 'Bearer test-admin' }
    });
    assert.equal(disabledUnderLoad.status, 201);
    await until(async () => !(await readActive()).includes('__none__'), 1000);
    await new Promise((resolve) => setTimeout(resolve, 200));
    const receivedAtDisable = (master.getOutput().match(/disable-under-load/g) || []).length;
    assert.ok(receivedAtDisable > 0 && receivedAtDisable < 100, 'debug must be disabled while the stream is active');
    await until(() => (workers[0].getOutput().match(/disable-under-load/g) || []).length === 100, 5000);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal((master.getOutput().match(/sustained-100/g) || []).length, 100);
    assert.equal((master.getOutput().match(/disable-under-load/g) || []).length, receivedAtDisable);
    assert.equal(await redis.exists(keys.events('__none__')), 0);

    const enabledAfterLoad = await fetch(`http://127.0.0.1:${masterPort}/debug/__none__/enable`, {
      method: 'POST', headers: { authorization: 'Bearer test-admin' }
    });
    assert.equal(enabledAfterLoad.status, 200);
    await until(async () => (await readActive()).includes('__none__'));
    await new Promise((resolve) => setTimeout(resolve, 1200));
    const beforeRestart = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'before-master-restart' })
    });
    assert.equal(beforeRestart.status, 200);
    await until(() => master.getOutput().includes('before-master-restart'));
    assert.equal(await redis.exists(keys.events('__none__')), 1);
    await stop(master);
    const restartedMaster = launchPod('master', path.join(temp, 'master'));
    processes.push(restartedMaster);
    await until(async () => {
      try {
        return (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).status === 200;
      } catch {
        if (restartedMaster.exitCode !== null) throw new Error('Restarted master exited before it became ready');
        return false;
      }
    }, 60000);
    const restartedViewer = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin' },
      body: '{}'
    });
    assert.equal(restartedViewer.status, 200);
    await new Promise((resolve) => setTimeout(resolve, 1200));
    const afterRestart = await fetch(`http://127.0.0.1:${workerPorts[0]}/test-debug`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ message: 'master-restarted' })
    });
    assert.equal(afterRestart.status, 200);
    await until(() => restartedMaster.getOutput().includes('master-restarted'), 20000);

    for (const [pod, port] of [['worker3', workerPorts[2]], ['master', masterPort]]) {
      const configId = createHash('sha256').update(`${instance}:${pod === 'master' ? 'master' : 'worker'}:${pod}`).digest('hex').slice(0, 8);
      const clientPattern = new RegExp(`redkern-cdbg-\\w+-${configId}-`);
      assert.match(await redis.client('LIST'), clientPattern);
      const removed = await fetch(`http://127.0.0.1:${port}/test-remove-plugin`, { method: 'POST' });
      assert.equal(removed.status, 200);
      await until(async () => !clientPattern.test(await redis.client('LIST')), 10000);
      assert.equal(await redis.exists(keys.pod(pod)), 1);
      if (pod === 'worker3') {
        const afterWorkerRemoval = await fetch(`http://127.0.0.1:${port}/test-debug`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ message: 'removed-worker-must-not-relay' })
        });
        assert.equal(afterWorkerRemoval.status, 200);
        await new Promise((resolve) => setTimeout(resolve, 1200));
        assert.doesNotMatch(restartedMaster.getOutput(), /removed-worker-must-not-relay/);
        const reloaded = await fetch(`http://127.0.0.1:${port}/test-reload-plugin`, { method: 'POST' });
        assert.equal(reloaded.status, 200);
        await until(async () => clientPattern.test(await redis.client('LIST')), 10000);
        const renewedViewer = await fetch(`http://127.0.0.1:${masterPort}/redkern/cdbg/viewers`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin' },
          body: '{}'
        });
        assert.equal(renewedViewer.status, 200);
        await new Promise((resolve) => setTimeout(resolve, 1200));
        const afterWorkerReload = await fetch(`http://127.0.0.1:${port}/test-debug`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ message: 'reloaded-worker-relays' })
        });
        assert.equal(afterWorkerReload.status, 200);
        await until(() => restartedMaster.getOutput().includes('reloaded-worker-relays'), 10000);
      } else {
        assert.equal(await redis.exists(keys.events('__none__')), 1);
        const route = await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } });
        assert.equal(route.status, 503);
        await redis.set(keys.viewers, 'test-reload-viewer', 'EX', 30);
        const reloaded = await fetch(`http://127.0.0.1:${port}/test-reload-plugin`, { method: 'POST' });
        assert.equal(reloaded.status, 200);
        await until(async () => (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).status === 200, 10000);
        assert.equal(await redis.exists(keys.events('__none__')), 1);
        const reloadSnapshot = await (await fetch(snapshotUrl, { headers: { authorization: 'Bearer test-admin' } })).json();
        assert.deepEqual(reloadSnapshot.debugNodes.map((node) => node.id),
          groupDebugIds);
        assert.equal(reloadSnapshot.flowRev, null);
        assert.ok(reloadSnapshot.pods.every((item) => item.flowComparisonKnown === false));
      }
    }
  } catch (error) {
    for (const child of processes) console.error(child.getOutput().slice(-12000));
    throw error;
  } finally {
    redis?.disconnect();
    for (const child of processes.reverse()) await stop(child);
    await rm(temp, { recursive: true, force: true });
  }
}

for (const encrypted of [false, true]) {
  test(`real Node-RED cluster relays debug output with ${encrypted ? 'encrypted' : 'plain'} Redis records`,
    { timeout: 120000 }, () => runCluster(encrypted));
}
