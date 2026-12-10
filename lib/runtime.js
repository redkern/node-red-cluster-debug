'use strict';

const { createHash, randomUUID } = require('node:crypto');
const kit = require('@redkern/node-red-kit');
const { createRedisClient } = require('@redkern/node-red-kit/redis');
const Redis = require('ioredis');
const { isExplicitlyEnabled, loadConfig } = require('./config.js');
const { createKeys, isNodeId } = require('./keys.js');
const { EventBuffer, flushBuffer } = require('./buffer.js');
const { createDebugPayload, encodeDebugPayload, publishPayload } = require('./codec.js');
const { StatusCache, encodeStatuses, decodeStatuses } = require('./status.js');
const { LogCache, encodeLogs, decodeLogs } = require('./logs.js');

const PLUGIN_ID = 'redkern-cluster-debug';
const PROCESS_STARTED_AT = Date.now();
const MAX_SNAPSHOT_LOGS = 5000;
const routeRegistries = new WeakMap();
const ACTIVE_SCRIPT = `
local function member(id)
  if id == '__none__' then return '!__none__' end
  return id
end
local wanted = {}
for i = 3, #ARGV, 2 do wanted[member(ARGV[i])] = true end
for _, id in ipairs(redis.call('HKEYS', KEYS[4])) do
  if not wanted[member(id)] then redis.call('HDEL', KEYS[4], id) end
end
local existing = redis.call('SMEMBERS', KEYS[1])
for _, id in ipairs(existing) do
  if id ~= '__none__' and not wanted[id] then
    redis.call('SREM', KEYS[1], id)
    local nodeId = id == '!__none__' and '__none__' or id
    redis.call('DEL', ARGV[1] .. ':events:' .. nodeId)
    redis.call('HDEL', KEYS[4], nodeId)
  end
end
if ARGV[2] == '0' then
  redis.call('SADD', KEYS[1], '__none__')
else
  redis.call('SREM', KEYS[1], '__none__')
  for i = 3, #ARGV, 2 do
    redis.call('SADD', KEYS[1], member(ARGV[i]))
    redis.call('HSET', KEYS[4], ARGV[i], ARGV[i + 1])
  end
end
redis.call('EXPIRE', KEYS[1], 60)
redis.call('EXPIRE', KEYS[4], 60)
local version = redis.call('INCR', KEYS[2])
redis.call('EXPIRE', KEYS[2], 60)
local ids = {}
local tokens = {}
for i = 3, #ARGV, 2 do
  ids[#ids + 1] = ARGV[i]
  tokens[ARGV[i]] = ARGV[i + 1]
end
local payload = cjson.encode({ version = version, ids = ids, tokens = tokens })
redis.call('PUBLISH', KEYS[3], payload)
return version
`;
const ACTIVE_READ_SCRIPT = `
return {redis.call('PTTL', KEYS[1]), redis.call('HGETALL', KEYS[2]), redis.call('GET', KEYS[3])}
`;
const UNVIEWED_CLEANUP_SCRIPT = `
if redis.call('EXISTS', KEYS[1]) ~= 0 then return 0 end
for i = 2, #KEYS do redis.call('DEL', KEYS[i]) end
return 1
`;
const VIEWER_SCRIPT = `
local lease = redis.call('GET', KEYS[1])
if not lease then
  lease = ARGV[1]
  redis.call('SET', KEYS[1], lease, 'EX', 30)
else
  redis.call('EXPIRE', KEYS[1], 30)
end
return lease
`;
const STATUS_SCRIPT = `
if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', 30)
return 1
`;

function start(RED, dependencies = {}) {
  if (!isExplicitlyEnabled(RED)) {
    RED.log.info('[redkern:cdbg] CDBG_DISABLED');
    return { state: 'disabled', reason: 'CDBG_DISABLED' };
  }

  const { palette, config, error } = loadConfig(RED);
  if (!config) {
    const details = error || palette.config?.errors?.map((issue) => issue.field).join(', ') || 'configuration is invalid';
    RED.log.error(`[redkern:cdbg] CDBG_CONFIG_INVALID: ${details}`);
    return { state: 'disabled', reason: 'CDBG_CONFIG_INVALID' };
  }
  if (config.role === 'master' && !RED.settings?.adminAuth) {
    RED.log.error('[redkern:cdbg] CDBG_ADMIN_AUTH_REQUIRED');
    return { state: 'disabled', reason: 'ADMIN_AUTH_REQUIRED' };
  }
  if (typeof RED.events?.on !== 'function' || typeof RED.events?.removeListener !== 'function') {
    RED.log.error('[redkern:cdbg] CDBG_CONFIG_INVALID: Node-RED runtime events are unavailable');
    return { state: 'disabled', reason: 'CDBG_CONFIG_INVALID' };
  }
  if (config.role === 'worker' && (!RED.hooks || typeof RED.hooks.add !== 'function' || typeof RED.hooks.remove !== 'function')) {
    RED.log.error('[redkern:cdbg] CDBG_CONFIG_INVALID: Node-RED onReceive hooks are unavailable');
    return { state: 'disabled', reason: 'CDBG_CONFIG_INVALID' };
  }

  const log = palette.plugin({ id: PLUGIN_ID }).log;
  const keys = createKeys(config.instance);
  const redisOptions = config.redis;
  const redisConstructor = dependencies.Redis || Redis;
  const redisFactory = dependencies.createRedisClient || createRedisClient;
  const handles = new Map();
  const handleLogger = {
    error(error, meta) {
      log.error(error, { key: `REDIS_${meta?.key || 'ERROR'}` });
    }
  };
  const configId = createHash('sha256').update(`${config.instance}:${config.role}:${config.pod}`).digest('hex').slice(0, 20);
  const makeHandle = (role) => redisFactory({
    ioredis: redisConstructor,
    domain: 'cdbg',
    configId: `${configId}${role[0]}`,
    role,
    mode: 'standalone',
    host: redisOptions.host,
    port: redisOptions.port,
    db: redisOptions.db,
    ...(redisOptions.username ? { username: redisOptions.username } : {}),
    ...(redisOptions.password ? { password: redisOptions.password } : {}),
    ...(redisOptions.tls ? { tls: redisOptions.tls } : {}),
    ...(role === 'blocking' ? { blockMs: 1000, commandTimeout: 5000 } : role === 'shared' ? { commandTimeout: 5000 } : {}),
    logger: handleLogger
  });
  try {
    handles.set('shared', makeHandle('shared'));
    if (config.role === 'worker') handles.set('subscriber', makeHandle('subscriber'));
    if (config.role === 'master') handles.set('blocking', makeHandle('blocking'));
  } catch (startupError) {
    for (const [role, handle] of handles) {
      try {
        handle.force();
      } catch (closeError) {
        log.warn(closeError, { key: `REDIS_START_CLEANUP_${role.toUpperCase()}` });
      }
    }
    log.error(startupError, { key: 'CDBG_REDIS_START_FAILED' });
    return { state: 'disabled', reason: 'CDBG_REDIS_START_FAILED' };
  }

  const runtime = config.role === 'master'
    ? startMaster(RED, { config, keys, handles, log, palette })
    : startWorker(RED, { config, keys, handles, log });
  const reconnectTimer = setInterval(() => {
    for (const [role, handle] of handles) {
      void handle.connect().catch((connectError) => log.warn(connectError, { key: `REDIS_CONNECT_${role.toUpperCase()}` }));
    }
  }, 10000);
  reconnectTimer.unref?.();

  for (const handle of handles.values()) {
    void handle.connect().catch((connectError) => log.warn(connectError, { key: 'REDIS_CONNECT_FAILED' }));
  }

  const originalClose = runtime.close;
  runtime.close = async (options) => {
    clearInterval(reconnectTimer);
    try {
      await originalClose?.(options);
    } finally {
      await Promise.all([...handles.values()].map((handle) => handle.close().catch((closeError) => {
        log.warn(closeError, { key: 'REDIS_CLOSE_FAILED' });
      })));
    }
  };
  log.info(`plugin ready; role=${config.role}; instance=${config.instance}`);
  return runtime;
}

function startMaster(RED, { config, keys, handles, log, palette, monotonicNow = () => performance.now() }) {
  log.warn('CDBG_AUTO_OFF_UNAVAILABLE: automatic debug-node shutoff is not implemented; disable debug nodes manually',
    { key: 'CDBG_AUTO_OFF_UNAVAILABLE' });
  const shared = handles.get('shared');
  const blocking = handles.get('blocking');
  const activeIds = new Set();
  const invalidDebugIds = new Set();
  const activations = new Map();
  const rates = new Map();
  const statuses = new StatusCache();
  const nodeLogs = new LogCache();
  const removeCatchErrorHook = installCatchErrorHook(
    RED, nodeLogs, () => monotonicNow() < viewerDeadline, log
  );
  const activationEpoch = randomUUID();
  let activationSequence = 0;
  let viewerDeadline = 0;
  let viewerLease = null;
  const cursors = new Map();
  const freshStreams = new Set();
  const knownPods = new Map();
  let flows = getFlowConfig(RED);
  let flowsReady = flows !== null;
  flows ||= [];
  let flowRev = getFlowRevision(RED);
  let lastRedisSync = 0;
  let writeQueue = Promise.resolve();
  let closed = false;
  let activeTimer;
  let heartbeatTimer;
  let viewerCleanupTimer;
  let queuesCleared = false;
  let readerPromise;
  const readerAbort = new AbortController();
  const routes = [];

  function refreshFlows(event) {
    const next = Array.isArray(event?.config?.flows) ? event.config.flows : getFlowConfig(RED);
    if (!next) return;
    flows = next;
    invalidDebugIds.clear();
    flowsReady = true;
    flowRev = event?.config?.rev || event?.config?.revision || getFlowRevision(RED);
  }

  function desiredActiveIds() {
    const result = new Set();
    for (const definition of flows) {
      if (definition?.type !== 'debug') continue;
      if (!isNodeId(definition.id)) {
        if (!invalidDebugIds.has(definition.id)) {
          invalidDebugIds.add(definition.id);
          const id = typeof definition.id === 'string' ? JSON.stringify(definition.id.slice(0, 128)) : '<non-string>';
          log.warn(`Debug node ID ${id} is not supported by cluster relay`, { key: 'INVALID_DEBUG_NODE_ID' });
        }
        continue;
      }
      const node = RED.nodes?.getNode?.(definition.id);
      if (node?.active ?? (definition.active !== false)) result.add(definition.id);
    }
    return result;
  }

  async function publishActive(force = false) {
    if (closed || !flowsReady) return;
    const next = desiredActiveIds();
    const changed = !sameSet(next, activeIds);
    if (changed) {
      queuesCleared = false;
      for (const id of activeIds) {
        if (!next.has(id)) {
          activations.delete(id);
          rates.delete(id);
          cursors.delete(id);
          freshStreams.delete(id);
          log.info(`CDBG_NODE_DISABLED nodeId=${id} user=unknown`);
        }
      }
      for (const id of next) {
        if (!activeIds.has(id)) {
          activations.set(id, `${activationEpoch}:${++activationSequence}`);
          log.info(`CDBG_NODE_ENABLED nodeId=${id} user=unknown`);
        }
      }
      activeIds.clear();
      for (const id of next) activeIds.add(id);
    }
    if (!changed && !force && Date.now() - lastRedisSync < 20000) return;
    if (shared.client.status !== 'ready') return;
    const ids = [...activeIds];
    const args = [keys.base, String(ids.length), ...ids.flatMap((id) => [id, activations.get(id)])];
    const operation = writeQueue.then(async () => {
      if (closed) return;
      await shared.client.eval(ACTIVE_SCRIPT, 4, keys.active, keys.activeVersion, keys.activeChanged, keys.activeTokens, ...args);
      lastRedisSync = Date.now();
    });
    writeQueue = operation.catch((writeError) => {
      log.warn(writeError, { key: 'ACTIVE_STATE_WRITE_FAILED' });
    });
    return operation;
  }

  function onFlowsStarted(event) {
    refreshFlows(event);
    void publishActive(true)?.catch((syncError) => log.warn(syncError, { key: 'ACTIVE_STATE_SYNC_FAILED' }));
  }
  RED.events.on('flows:started', onFlowsStarted);

  function pruneRate(rate, timestamp) {
    for (const [time, count] of rate.buckets) {
      if (time > timestamp - 60000) break;
      rate.count -= count;
      rate.buckets.delete(time);
    }
  }

  function onComms(event) {
    const message = event?.data;
    if (closed || event?.topic !== 'debug' || !message || typeof message.id !== 'string' ||
        message.level != null || message.redkernCdbgKind === 'dropped' ||
        !isMasterNodeActive(RED, message.id)) return;
    const timestamp = Math.floor(monotonicNow());
    if (timestamp >= viewerDeadline) return;
    if (!activeIds.has(message.id)) {
      if (!flows.some((definition) => definition?.type === 'debug' && definition.id === message.id)) return;
      void publishActive(false).catch((syncError) => log.warn(syncError, { key: 'ACTIVE_STATE_SYNC_FAILED' }));
      if (!activeIds.has(message.id)) return;
    }
    let rate = rates.get(message.id);
    if (!rate) {
      rate = { count: 0, buckets: new Map() };
      rates.set(message.id, rate);
    }
    pruneRate(rate, timestamp);
    rate.buckets.set(timestamp, (rate.buckets.get(timestamp) || 0) + 1);
    rate.count++;
  }
  RED.events.on('comms', onComms);
  const onStatus = makeStatusListener(statuses, () => monotonicNow() < viewerDeadline, log);
  RED.events.on('node-status', onStatus);
  const removeLogHandler = installNodeLogHandler(RED, nodeLogs, () => monotonicNow() < viewerDeadline, log);
  const clearStatuses = () => statuses.clear();
  RED.events.on('flows:stopping', clearStatuses);
  RED.events.on('flows:stopped', clearStatuses);

  activeTimer = setInterval(() => {
    void publishActive(false)?.catch((syncError) => log.warn(syncError, { key: 'ACTIVE_STATE_SYNC_FAILED' }));
  }, 100);
  activeTimer.unref?.();

  function createRoute(path, method, handler) {
    const routeOwner = RED.httpAdmin || RED;
    let registries = routeRegistries.get(routeOwner);
    if (!registries) {
      registries = new Map();
      routeRegistries.set(routeOwner, registries);
    }
    const key = `${method} ${path}`;
    let route = registries.get(key);
    if (!route) {
      route = palette.createRouteRegistry({
        method,
        path,
        permission: palette.names.permRead,
        handler(request, response, entries) {
          return entries.get(PLUGIN_ID)(request, response);
        }
      });
      registries.set(key, route);
    }
    routes.push(route);
    route.add(PLUGIN_ID, handler);
  }

  createRoute('/snapshot', 'GET', async (_request, response) => {
    void publishActive(false).catch((syncError) => log.warn(syncError, { key: 'ACTIVE_STATE_SYNC_FAILED' }));
    const redisPods = await readPods(shared.client, keys.podPattern);
    const lease = await shared.client.get(keys.viewers);
    const remoteStatuses = lease && lease === viewerLease
      ? await readStatuses(shared.client, keys.statusPattern, config.encryptKey, lease, log)
      : [];
    const now = Date.now();
    for (const item of redisPods) {
      const updatedAt = Number(item.heartbeat?.at) || now;
      knownPods.set(item.pod, { ...item.heartbeat, pod: item.pod, lastSeen: updatedAt });
    }
    for (const [pod, heartbeat] of knownPods) {
      if (now - heartbeat.lastSeen >= 10 * 60 * 1000) knownPods.delete(pod);
    }
    const localHeartbeat = makeHeartbeat(RED, config, 0, 0, flowRev);
    knownPods.set(config.pod, { ...localHeartbeat, pod: config.pod, lastSeen: now });
    const pods = [...knownPods.values()]
      .filter((pod) => now - pod.lastSeen < 10 * 60 * 1000)
      .map((pod) => ({
        ...pod,
        state: now - pod.lastSeen > 30000 ? 'lost' : 'online',
        flowComparisonKnown: Boolean(flowRev && pod.flowRev),
        flowsDiffer: Boolean(flowRev && pod.flowRev && pod.flowRev !== flowRev)
      }))
      .sort((left, right) => left.pod.localeCompare(right.pod));
    const timestamp = Math.floor(monotonicNow());
    const currentLease = lease && lease === viewerLease && timestamp < viewerDeadline &&
      await shared.client.get(keys.viewers) === lease;
    if (!currentLease) {
      statuses.clear();
      nodeLogs.clear();
    }
    const debugNodes = flows
      .filter((definition) => definition?.type === 'debug' && activeIds.has(definition.id))
      .map((definition) => {
        const rate = rates.get(definition.id);
        if (rate) pruneRate(rate, timestamp);
        return {
          id: definition.id,
          name: RED.nodes?.getNode?.(definition.id)?.name || definition.name || definition.id,
          activation: activations.get(definition.id),
          messagesPerMinute: rate?.count || 0
        };
      });
    const softLimit = getSoftLimit(debugNodes, config.softLimits);
    const onlinePods = new Set(pods.filter((pod) => pod.state === 'online').map((pod) => pod.pod));
    const remoteLogs = currentLease
      ? await readNodeLogs(shared.client, keys.logsPattern, config.encryptKey, lease, log, onlinePods, config.pod)
      : { entries: [], truncated: false };
    const leaseStillCurrent = currentLease && monotonicNow() < viewerDeadline &&
      await shared.client.get(keys.viewers) === lease;
    const nodeStatuses = currentLease
      ? remoteStatuses.filter((entry) => entry.pod !== config.pod && onlinePods.has(entry.pod))
        .concat(statuses.values().map((entry) => ({ ...entry, pod: config.pod })))
      : [];
    const logs = leaseStillCurrent
      ? remoteLogs.entries
        .concat(nodeLogs.values().map((entry) => ({ ...entry, pod: config.pod })))
        .sort((left, right) => right.timestamp - left.timestamp)
      : [];
    const logsTruncated = Boolean(leaseStillCurrent && (remoteLogs.truncated || logs.length > MAX_SNAPSHOT_LOGS));
    response.json({ role: 'master', instance: config.instance, flowRev, pods, debugNodes,
      heat: config.heat, softLimit, masterPod: config.pod, nodeStatuses: leaseStillCurrent ? nodeStatuses : [],
      logs: logs.slice(0, MAX_SNAPSHOT_LOGS), logsTruncated });
  });
  createRoute('/viewers', 'POST', async (_request, response) => {
    const lease = await shared.client.eval(VIEWER_SCRIPT, 1, keys.viewers, randomUUID());
    if (lease !== viewerLease || monotonicNow() >= viewerDeadline) {
      statuses.clear();
      nodeLogs.clear();
    }
    viewerLease = lease;
    viewerDeadline = monotonicNow() + 30000;
    response.json({ ok: true });
  });

  async function writeHeartbeat() {
    if (closed) return;
    const heartbeat = makeHeartbeat(RED, config, 0, 0, flowRev);
    if (shared.client.status !== 'ready') return;
    await shared.client.set(keys.pod(config.pod), JSON.stringify(heartbeat), 'EX', 30)
      .catch((heartbeatError) => log.warn(heartbeatError, { key: 'HEARTBEAT_WRITE_FAILED' }));
  }
  heartbeatTimer = setInterval(() => { void writeHeartbeat(); }, 10000);
  heartbeatTimer.unref?.();
  shared.client.on('ready', () => {
    void writeHeartbeat();
    void publishActive(true)?.catch((syncError) => log.warn(syncError, { key: 'ACTIVE_STATE_SYNC_FAILED' }));
  });

  async function clearQueuesWithoutViewer() {
    if (closed || shared.client.status !== 'ready') return;
    try {
      if (queuesCleared) {
        if (await shared.client.exists(keys.viewers)) queuesCleared = false;
        return;
      }
      if (!await clearUnviewedQueues(shared.client, keys)) return;
      for (const id of activeIds) {
        cursors.delete(id);
        freshStreams.add(id);
      }
      queuesCleared = true;
    } catch (cleanupError) {
      log.warn(cleanupError, { key: 'VIEWER_QUEUE_CLEANUP_FAILED' });
    }
  }
  viewerCleanupTimer = setInterval(() => {
    void clearQueuesWithoutViewer();
  }, 1000);
  viewerCleanupTimer.unref?.();
  void clearQueuesWithoutViewer();

  readerPromise = readDebugEvents(RED, {
    config, keys, shared, blocking, activeIds, cursors, freshStreams, getFlowRev: () => flowRev, log,
    getViewerLease: () => monotonicNow() < viewerDeadline ? viewerLease : null,
    getActivation: (id) => activations.get(id),
    isClosed: () => closed,
    signal: readerAbort.signal
  });
  void writeHeartbeat();
  void publishActive(true)?.catch((syncError) => log.warn(syncError, { key: 'ACTIVE_STATE_SYNC_FAILED' }));

  return {
    state: 'ready',
    role: 'master',
    activeIds,
    async close({ cleanupRedis = true } = {}) {
      closed = true;
      readerAbort.abort();
      clearInterval(activeTimer);
      clearInterval(heartbeatTimer);
      clearInterval(viewerCleanupTimer);
      RED.events.removeListener('flows:started', onFlowsStarted);
      RED.events.removeListener('comms', onComms);
      RED.events.removeListener('node-status', onStatus);
      removeLogHandler();
      removeCatchErrorHook();
      RED.events.removeListener('flows:stopping', clearStatuses);
      RED.events.removeListener('flows:stopped', clearStatuses);
      for (const route of routes) route.remove(PLUGIN_ID);
      await readerPromise;
      if (!cleanupRedis) return;
      try {
        const eventKeys = await scanKeys(shared.client, keys.eventPattern);
        if (eventKeys.length) await shared.client.del(...eventKeys);
        await shared.client.del(keys.active, keys.activeVersion, keys.activeTokens, keys.viewers, keys.pod(config.pod));
      } catch (cleanupError) {
        log.warn(cleanupError, { key: 'CLEANUP_FAILED' });
      }
    }
  };
}

function getSoftLimit(debugNodes, limits) {
  const rate = debugNodes.reduce((total, node) => total + node.messagesPerMinute, 0);
  return {
    active: debugNodes.length > limits.softMaxNodes || rate > limits.softMaxRate,
    nodes: debugNodes.length,
    rate,
    nodeLimit: limits.softMaxNodes,
    rateLimit: limits.softMaxRate,
    noisiest: [...debugNodes]
      .sort((left, right) => right.messagesPerMinute - left.messagesPerMinute || left.id.localeCompare(right.id))
      .slice(0, 3).map((node) => node.id)
  };
}

async function clearUnviewedQueues(client, keys) {
  if (await client.exists(keys.viewers)) return false;
  const eventKeys = await scanKeys(client, keys.eventPattern);
  return Boolean(await client.eval(UNVIEWED_CLEANUP_SCRIPT, eventKeys.length + 1, keys.viewers, ...eventKeys));
}

function startWorker(RED, { config, keys, handles, log }) {
  const shared = handles.get('shared');
  const subscriber = handles.get('subscriber');
  const buffer = new EventBuffer();
  const counts = { published: 0, dropped: 0 };
  const recentCounts = new Map();
  const statuses = new StatusCache();
  const nodeLogs = new LogCache();
  let authoritativeActive = null;
  let activeStateRevision = 0;
  let activeVersion = 0;
  let stateRefreshing = false;
  let activeDeadline = 0;
  let viewersDeadline = 0;
  let viewerLease = null;
  let redisStateReady = false;
  let flowRev = getFlowRevision(RED);
  let closed = false;
  let pollTimer;
  let flushTimer;
  let heartbeatTimer;
  let statusTimer;
  let logTimer;
  let statusFlushing = false;
  let lastStatusVersion = -1;
  let lastStatusWrite = 0;
  let logFlushing = false;
  let lastLogVersion = -1;
  let lastLogWrite = 0;
  let flushing = false;
  let flows = getFlowConfig(RED) || [];
  const preparedExpressions = new Map();
  const maxLength = Number(RED.settings?.debugMaxLength) || 1000;

  function addCount(key, amount = 1) {
    counts[key] += amount;
    const timestamp = Date.now();
    const bucket = recentCounts.get(timestamp) || { published: 0, dropped: 0 };
    bucket[key] += amount;
    recentCounts.set(timestamp, bucket);
  }

  function lastMinuteCounts() {
    const cutoff = Date.now() - 60000;
    let published = 0;
    let dropped = 0;
    for (const [timestamp, bucket] of recentCounts) {
      if (timestamp <= cutoff) {
        recentCounts.delete(timestamp);
        continue;
      }
      published += bucket.published;
      dropped += bucket.dropped;
    }
    return { published, dropped };
  }

  function currentLocalActive(nodeId) {
    const definition = flows.find((item) => item?.id === nodeId && item.type === 'debug');
    return Boolean(definition && definition.active !== false);
  }

  function isActive(nodeId) {
    if (authoritativeActive && Date.now() < activeDeadline) return authoritativeActive.has(nodeId);
    return currentLocalActive(nodeId);
  }

  function currentActivation(nodeId) {
    return authoritativeActive && Date.now() < activeDeadline ? authoritativeActive.get(nodeId) : null;
  }

  function applyActiveState(next, ttl, version) {
    if (Date.now() < activeDeadline && version < activeVersion) return;
    for (const id of buffer.nodeIds()) {
      if (Date.now() >= activeDeadline || authoritativeActive?.get(id) !== next.get(id)) buffer.clearNode(id);
    }
    authoritativeActive = next;
    activeDeadline = Date.now() + ttl;
    activeVersion = version;
    activeStateRevision++;
  }

  function updateActive(message) {
    try {
      const parsed = JSON.parse(message);
      if (!Number.isSafeInteger(parsed.version) || parsed.version < 1 ||
          !parsed.tokens || typeof parsed.tokens !== 'object' || Array.isArray(parsed.tokens) ||
          Object.entries(parsed.tokens).some(([id, token]) => !isNodeId(id) || typeof token !== 'string' || !token)) {
        throw new TypeError('invalid active state message');
      }
      applyActiveState(new Map(Object.entries(parsed.tokens)), 60000, parsed.version);
    } catch (error) {
      log.warn(error, { key: 'ACTIVE_STATE_MESSAGE_INVALID' });
    }
  }

  function refreshFlows(event) {
    const next = Array.isArray(event?.config?.flows) ? event.config.flows : getFlowConfig(RED);
    if (!next) return;
    flows = next;
    flowRev = event?.config?.rev || event?.config?.revision || getFlowRevision(RED);
    const configuredIds = new Set(flows.filter((item) => item?.type === 'debug').map((item) => item.id));
    for (const id of buffer.nodeIds()) {
      if (!configuredIds.has(id)) buffer.clearNode(id);
    }
    preparedExpressions.clear();
  }
  RED.events.on('flows:started', refreshFlows);
  const onStatus = makeStatusListener(statuses, () => Date.now() < viewersDeadline, log);
  RED.events.on('node-status', onStatus);
  const removeLogHandler = installNodeLogHandler(RED, nodeLogs, () => Date.now() < viewersDeadline, log);
  const removeCatchErrorHook = installCatchErrorHook(
    RED, nodeLogs, () => Date.now() < viewersDeadline, log
  );
  const clearStatuses = () => statuses.clear();
  RED.events.on('flows:stopping', clearStatuses);
  RED.events.on('flows:stopped', clearStatuses);

  function onReceive(event) {
    const node = event?.destination?.node;
    if (closed || !node || node.type !== 'debug' || !isNodeId(node.id) ||
        !isActive(node.id) || Date.now() >= viewersDeadline) return;
    const definition = flows.find((item) => item?.id === node.id);
    if (!definition || definition.tosidebar === false) return;
    const lease = viewerLease;
    const activation = currentActivation(node.id);
    try {
      const message = event.msg;
      if (message && Object.hasOwn(message, 'status') && message.status &&
          Object.hasOwn(message.status, 'source') && message.status.source &&
          Object.hasOwn(message.status.source, 'id') && message.status.source.id === node.id) return;
      const payload = createDebugPayload(RED, node, definition, message, maxLength, preparedExpressions);
      const enqueue = (value) => {
        if (closed || lease !== viewerLease || activation !== currentActivation(node.id) ||
            !isActive(node.id) || Date.now() >= viewersDeadline) return;
        const result = encodeDebugPayload(RED, value, maxLength, config.encryptKey);
        const accepted = buffer.push(node.id, {
          nodeId: node.id,
          pod: config.pod,
          timestamp: Date.now(),
          lease,
          activation,
          flowRev,
          name: definition.name || node.name || node.id,
          z: node.z || definition.z,
          ...result
        });
        if (!accepted) addCount('dropped');
      };
      if (payload && typeof payload.then === 'function') {
        void payload.then(enqueue).catch((error) => {
          addCount('dropped');
          log.warn(error, { key: 'DEBUG_VALUE_ENCODE_FAILED' });
        });
      } else {
        enqueue(payload);
      }
    } catch (error) {
      addCount('dropped');
      log.warn(error, { key: 'DEBUG_VALUE_ENCODE_FAILED' });
    }
  }

  const hooks = RED.hooks;
  if (!hooks || typeof hooks.add !== 'function' || typeof hooks.remove !== 'function') {
    log.error('Node-RED onReceive hooks are unavailable', { key: 'CDBG_CONFIG_INVALID' });
    return { state: 'disabled', reason: 'HOOKS_UNAVAILABLE', close: async () => {} };
  }
  hooks.add('onReceive.redkern-cdbg', onReceive);

  subscriber.client.on('ready', () => {
    if (closed) return;
    void subscriber.client.subscribe(keys.activeChanged)
      .catch((error) => log.warn(error, { key: 'ACTIVE_SUBSCRIBE_FAILED' }));
  });
  subscriber.client.on('message', (channel, message) => {
    if (!closed && channel === keys.activeChanged) updateActive(message);
  });

  async function refreshState() {
    if (closed || stateRefreshing) return;
    if (shared.client.status !== 'ready') {
      redisStateReady = false;
      return;
    }
    stateRefreshing = true;
    try {
      const lease = await shared.client.get(keys.viewers);
      const viewerTtl = await shared.client.pttl(keys.viewers);
      const nextLease = viewerTtl > 0 ? lease : null;
      if (nextLease !== viewerLease) {
        statuses.clear();
        nodeLogs.clear();
        lastStatusVersion = -1;
        lastLogVersion = -1;
        buffer.take();
      }
      viewerLease = nextLease;
      viewersDeadline = viewerLease && viewerTtl > 0 ? Date.now() + viewerTtl : 0;
      const revision = activeStateRevision;
      const [activeTtl, tokens, rawVersion] = await shared.client.eval(ACTIVE_READ_SCRIPT, 3,
        keys.active, keys.activeTokens, keys.activeVersion);
      redisStateReady = activeTtl > 0;
      if (activeTtl > 0 && revision === activeStateRevision) {
        const version = Number(rawVersion);
        if (!Array.isArray(tokens) || tokens.length % 2 !== 0 || !Number.isSafeInteger(version) || version < 1) {
          throw new TypeError('invalid active state');
        }
        const next = new Map();
        for (let index = 0; index < tokens.length; index += 2) {
          if (!isNodeId(tokens[index]) || typeof tokens[index + 1] !== 'string' || !tokens[index + 1]) {
            throw new TypeError('invalid active state');
          }
          next.set(tokens[index], tokens[index + 1]);
        }
        applyActiveState(next, activeTtl, version);
      } else if (authoritativeActive && Date.now() >= activeDeadline) {
        authoritativeActive = null;
      }
    } catch (error) {
      redisStateReady = false;
      log.warn(error, { key: 'STATE_REFRESH_FAILED' });
      if (Date.now() >= activeDeadline) authoritativeActive = null;
      if (Date.now() >= viewersDeadline) viewersDeadline = 0;
    } finally {
      stateRefreshing = false;
    }
  }

  pollTimer = setInterval(() => {
    void refreshState();
  }, 1000);
  pollTimer.unref?.();

  flushTimer = setInterval(() => {
    if (closed || flushing || shared.client.status !== 'ready' || !redisStateReady ||
        !viewerLease || Date.now() >= viewersDeadline) return;
    flushing = true;
    const lease = viewerLease;
    const tokens = new Map(authoritativeActive || []);
    void flushBuffer(shared.client, buffer, keys, (publishedCount) => {
      addCount('published', publishedCount);
    }, (droppedCount, error) => {
      addCount('dropped', droppedCount);
      if (error) log.warn(error, { key: 'EVENT_FLUSH_FAILED' });
    }, config.pod, lease, tokens, (id) => !closed && viewerLease === lease &&
      Date.now() < viewersDeadline && tokens.get(id) === currentActivation(id)).catch((error) => {
      log.warn(error, { key: 'EVENT_FLUSH_FAILED' });
    }).finally(() => { flushing = false; });
  }, 100);
  flushTimer.unref?.();

  statusTimer = setInterval(() => {
    if (closed) return;
    if (Date.now() >= viewersDeadline) {
      statuses.clear();
      lastStatusVersion = -1;
      return;
    }
    if (statusFlushing || shared.client.status !== 'ready' ||
        (lastStatusVersion === statuses.version && Date.now() - lastStatusWrite < 10000)) return;
    const version = statuses.version;
    let value;
    try {
      value = encodeStatuses(statuses.values(), config.encryptKey, viewerLease);
    } catch (error) {
      log.warn(error, { key: 'STATUS_ENCODE_FAILED' });
      return;
    }
    statusFlushing = true;
    void shared.client.eval(STATUS_SCRIPT, 2, keys.status(config.pod), keys.viewers, value, viewerLease)
      .then((written) => {
        if (written) {
          lastStatusVersion = version;
          lastStatusWrite = Date.now();
        }
      })
      .catch((error) => log.warn(error, { key: 'STATUS_WRITE_FAILED' }))
      .finally(() => { statusFlushing = false; });
  }, 1000);
  statusTimer.unref?.();

  logTimer = setInterval(() => {
    if (closed) return;
    if (Date.now() >= viewersDeadline) {
      nodeLogs.clear();
      lastLogVersion = -1;
      return;
    }
    if (logFlushing || shared.client.status !== 'ready' ||
        (lastLogVersion === nodeLogs.version && Date.now() - lastLogWrite < 10000)) return;
    const version = nodeLogs.version;
    let value;
    try {
      value = encodeLogs(nodeLogs.values(), config.encryptKey, viewerLease);
    } catch (error) {
      log.warn(error, { key: 'NODE_LOG_ENCODE_FAILED' });
      return;
    }
    logFlushing = true;
    void shared.client.eval(STATUS_SCRIPT, 2, keys.logs(config.pod), keys.viewers, value, viewerLease)
      .then((written) => {
        if (written) {
          lastLogVersion = version;
          lastLogWrite = Date.now();
        }
      })
      .catch((error) => log.warn(error, { key: 'NODE_LOG_WRITE_FAILED' }))
      .finally(() => { logFlushing = false; });
  }, 1000);
  logTimer.unref?.();

  async function writeHeartbeat() {
    if (closed) return;
    const intervalCounts = lastMinuteCounts();
    const heartbeat = makeHeartbeat(RED, config, intervalCounts.published, intervalCounts.dropped, flowRev);
    if (shared.client.status !== 'ready') return;
    await shared.client.set(keys.pod(config.pod), JSON.stringify(heartbeat), 'EX', 30)
      .catch((error) => log.warn(error, { key: 'HEARTBEAT_WRITE_FAILED' }));
  }
  heartbeatTimer = setInterval(() => { void writeHeartbeat(); }, 10000);
  heartbeatTimer.unref?.();
  shared.client.on('ready', () => { void writeHeartbeat(); });
  shared.client.on('close', () => { redisStateReady = false; activeVersion = 0; });

  void refreshState();
  void writeHeartbeat();

  return {
    state: 'ready',
    role: 'worker',
    buffer,
    counts,
    async close({ cleanupRedis = true } = {}) {
      closed = true;
      clearInterval(pollTimer);
      clearInterval(flushTimer);
      clearInterval(heartbeatTimer);
      clearInterval(statusTimer);
      clearInterval(logTimer);
      hooks.remove('onReceive.redkern-cdbg');
      RED.events.removeListener('flows:started', refreshFlows);
      RED.events.removeListener('node-status', onStatus);
      removeLogHandler();
      removeCatchErrorHook();
      RED.events.removeListener('flows:stopping', clearStatuses);
      RED.events.removeListener('flows:stopped', clearStatuses);
      if (!cleanupRedis) return;
      try {
        await shared.client.del(keys.pod(config.pod), keys.status(config.pod), keys.logs(config.pod));
      } catch (error) {
        log.warn(error, { key: 'CLEANUP_FAILED' });
      }
    }
  };
}

async function readDebugEvents(RED, { config, keys, shared, blocking, activeIds, cursors, freshStreams, getFlowRev, getViewerLease, getActivation, log, isClosed, signal }) {
  const streamKeys = new Map();
  while (!isClosed()) {
    if (blocking.client.status !== 'ready' || shared.client.status !== 'ready') {
      await delay(100, signal);
      continue;
    }
    const ids = [...activeIds];
    if (!ids.length) {
      await delay(250, signal);
      continue;
    }
    for (const id of ids) {
      if (!cursors.has(id)) {
        cursors.set(id, '0-0');
        freshStreams.add(id);
      }
      streamKeys.set(id, keys.events(id));
    }
    const streamIds = ids.map((id) => cursors.get(id) || '0-0');
    try {
      const response = await blocking.client.xread(
        'BLOCK', 1000, 'COUNT', 200, 'STREAMS',
        ...ids.map((id) => streamKeys.get(id)),
        ...streamIds
      );
      if (!response) {
        await delay(50, signal);
        continue;
      }
      for (const [stream, entries] of response) {
        const id = ids.find((nodeId) => streamKeys.get(nodeId) === stream);
        if (!id || !activeIds.has(id)) continue;
        const wasFresh = freshStreams.has(id);
        if (entries.length < 200) freshStreams.delete(id);
        for (const [entryId, fields] of entries) {
          cursors.set(id, entryId);
          const record = parseStreamRecord(fields);
          if (!record || !record.lease || record.lease !== getViewerLease() ||
              !record.activation || record.activation !== getActivation(id) ||
              !activeIds.has(id) || !isMasterNodeActive(RED, id)) continue;
          if (wasFresh && Date.now() - Number(record.timestamp || 0) > 30000) continue;
          if (record.kind === 'dropped') {
            const warning = {
              id,
              name: `redkern-cluster-debug · ${record.pod || 'unknown'}`,
              msg: `${record.count} messages from pod ${record.pod} not delivered`,
              redkernCdbgKind: 'dropped'
            };
            RED.comms.publish('debug', RED.util.encodeObject(warning, { maxLength: 1000 }));
            continue;
          }
          record.flowsDiffer = Boolean(record.flowRev && getFlowRev() && record.flowRev !== getFlowRev());
          try {
            publishPayload(RED, record, record.pod || 'unknown', config.encryptKey);
          } catch (error) {
            log.warn(error, { key: 'DEBUG_EVENT_DECODE_FAILED' });
          }
        }
      }
    } catch (error) {
      log.warn(error, { key: 'DEBUG_STREAM_READ_FAILED' });
      await delay(500, signal);
    }
    for (const id of [...cursors.keys()]) {
      if (!activeIds.has(id)) {
        cursors.delete(id);
        freshStreams.delete(id);
        streamKeys.delete(id);
      }
    }
    if (shared.client.status !== 'ready') await delay(250, signal);
  }
}

function parseStreamRecord(fields) {
  const data = {};
  for (let index = 0; index < fields.length; index += 2) data[fields[index]] = fields[index + 1];
  if (!data.record) return null;
  try {
    return JSON.parse(data.record);
  } catch {
    return null;
  }
}

function makeStatusListener(cache, hasViewer, log) {
  let lastWarning = -Infinity;
  return (event) => {
    if (!hasViewer()) return;
    try {
      cache.update(event);
    } catch (error) {
      const now = Date.now();
      if (now - lastWarning >= 10000) {
        lastWarning = now;
        log.warn(error, { key: 'STATUS_EVENT_INVALID' });
      }
    }
  };
}

function installNodeLogHandler(RED, cache, hasViewer, log) {
  if (typeof RED.log?.addHandler !== 'function' || typeof RED.log?.removeHandler !== 'function') {
    log.warn('Node-RED log handlers are unavailable', { key: 'NODE_LOG_HANDLER_UNAVAILABLE' });
    return () => {};
  }
  let lastWarning = -Infinity;
  let lastEvictionWarning = -Infinity;
  const handler = {
    emit(type, event) {
      if (type !== 'log' || !hasViewer()) return;
      try {
        const evicted = cache.add(event);
        if (evicted && Date.now() - lastEvictionWarning >= 10000) {
          lastEvictionWarning = Date.now();
          log.warn('Node log cache is full; older entries were discarded', { key: 'NODE_LOG_CACHE_FULL' });
        }
      } catch (error) {
        const now = Date.now();
        if (now - lastWarning >= 10000) {
          lastWarning = now;
          log.warn(error, { key: 'NODE_LOG_EVENT_INVALID' });
        }
      }
    }
  };
  RED.log.addHandler(handler);
  return () => RED.log.removeHandler(handler);
}

function installCatchErrorHook(RED, cache, hasViewer, log) {
  const hooks = RED.hooks;
  if (typeof hooks?.add !== 'function' || typeof hooks?.remove !== 'function') {
    log.warn('Node-RED receive hooks are unavailable; Catch-node errors will not be observed', {
      key: 'CATCH_ERROR_HOOK_UNAVAILABLE'
    });
    return () => {};
  }
  const seen = new Set();
  let clearQueued = false;
  let lastWarning = -Infinity;
  const hookId = 'onReceive.redkern-cdbg-catch';
  hooks.add(hookId, (event) => {
    if (!hasViewer()) return;
    try {
      const destination = ownDataValue(event, 'destination');
      const node = ownDataValue(destination, 'node');
      if (ownDataValue(node, 'type') !== 'catch') return;

      const message = ownDataValue(event, 'msg');
      const error = ownDataValue(message, 'error');
      const source = ownDataValue(error, 'source');
      const id = ownDataValue(source, 'id');
      const text = ownDataValue(error, 'message');
      if (!isNodeId(id) || typeof text !== 'string') return;
      if (Buffer.byteLength(text) > 8192) throw new RangeError('Catch error message limit exceeded');

      const sourceCount = ownDataValue(source, 'count');
      const messageId = ownDataValue(message, '_msgid');
      const key = JSON.stringify([id, sourceCount, messageId, text]);
      if (seen.has(key)) return;
      seen.add(key);
      if (!clearQueued) {
        clearQueued = true;
        queueMicrotask(() => {
          seen.clear();
          clearQueued = false;
        });
      }
      cache.add({ id, level: 20, msg: text, timestamp: Date.now() });
    } catch (error) {
      const now = Date.now();
      if (now - lastWarning >= 10000) {
        lastWarning = now;
        log.warn(error, { key: 'CATCH_ERROR_EVENT_INVALID' });
      }
    }
  });
  return () => hooks.remove(hookId);
}

function ownDataValue(object, key) {
  if (!object || (typeof object !== 'object' && typeof object !== 'function')) return undefined;
  const descriptor = Object.getOwnPropertyDescriptor(object, key);
  return descriptor && Object.hasOwn(descriptor, 'value') ? descriptor.value : undefined;
}

async function readNodeLogs(client, pattern, key, lease, log, onlinePods, localPod) {
  const found = (await scanKeys(client, pattern)).filter((name) => {
    const pod = Buffer.from(name.slice(name.lastIndexOf(':') + 1), 'base64url').toString();
    return pod !== localPod && onlinePods.has(pod);
  });
  const result = [];
  let truncated = false;
  for (let offset = 0; offset < found.length; offset += 16) {
    const batch = found.slice(offset, offset + 16);
    const values = await client.mget(...batch);
    batch.forEach((name, index) => {
      if (values[index] === null) return;
      const pod = Buffer.from(name.slice(name.lastIndexOf(':') + 1), 'base64url').toString();
      try {
        const entries = decodeLogs(values[index], key, lease);
        if (entries === null) {
          log.warn(`Node log data from ${pod} is encrypted but no key is configured`, { key: 'NODE_LOG_KEY_MISSING' });
          return;
        }
        result.push(...entries.map((entry) => ({ ...entry, pod })));
      } catch (error) {
        log.warn(error, { key: 'NODE_LOG_DECODE_FAILED' });
      }
    });
    if (result.length > MAX_SNAPSHOT_LOGS) {
      result.sort((left, right) => right.timestamp - left.timestamp);
      result.length = MAX_SNAPSHOT_LOGS;
      truncated = true;
    }
  }
  return { entries: result, truncated };
}

async function readStatuses(client, pattern, key, lease, log) {
  const found = await scanKeys(client, pattern);
  if (!found.length) return [];
  const values = await client.mget(...found);
  const result = [];
  found.forEach((name, index) => {
    if (values[index] === null) return;
    const pod = Buffer.from(name.slice(name.lastIndexOf(':') + 1), 'base64url').toString();
    try {
      const statuses = decodeStatuses(values[index], key, lease);
      if (statuses === null) {
        log.warn(`Status data from ${pod} is encrypted but no key is configured`, { key: 'STATUS_KEY_MISSING' });
        return;
      }
      result.push(...statuses.map((entry) => ({ ...entry, pod })));
    } catch (error) {
      log.warn(error, { key: 'STATUS_DECODE_FAILED' });
    }
  });
  return result;
}

async function readPods(client, pattern) {
  const found = await scanKeys(client, pattern);
  if (!found.length) return [];
  const values = await client.mget(...found);
  return found.map((key, index) => {
    const encodedPod = key.slice(key.lastIndexOf(':') + 1);
    const pod = Buffer.from(encodedPod, 'base64url').toString();
    try {
      return { pod, heartbeat: JSON.parse(values[index] || '{}') };
    } catch {
      return { pod, heartbeat: {} };
    }
  });
}

async function scanKeys(client, pattern) {
  const found = [];
  let cursor = '0';
  do {
    const [next, keys] = await client.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
    cursor = next;
    found.push(...keys);
  } while (cursor !== '0');
  return found;
}

function makeHeartbeat(RED, config, published, dropped, flowRev) {
  const since = Number(RED.settings?.runtimeStartTime) || 0;
  return {
    pod: config.pod,
    role: config.role,
    nodeRedVersion: RED.settings?.version || process.env.NODE_RED_VERSION || 'unknown',
    pluginVersion: require('../package.json').version,
    flowRev: flowRev ?? getFlowRevision(RED),
    startedAt: since || PROCESS_STARTED_AT,
    at: Date.now(),
    published,
    dropped
  };
}

function getFlowConfig(RED) {
  const active = RED.nodes?.getFlows?.();
  if (Array.isArray(active?.flows)) return active.flows;
  if (typeof RED.nodes?.eachNode !== 'function') return null;
  const flows = [];
  try {
    RED.nodes.eachNode((node) => flows.push(node));
  } catch (error) {
    if (!(error instanceof TypeError) || !/null.*allNodes|allNodes.*null/.test(error.message)) throw error;
    RED.log.debug('[redkern:cdbg] Flow configuration is not available until Node-RED loads flows');
    return null;
  }
  return flows;
}

function getFlowRevision(RED) {
  const active = RED.nodes?.getFlows?.();
  if (active?.rev || active?.revision) return active.rev || active.revision;
  return null;
}

function isMasterNodeActive(RED, nodeId) {
  const node = RED.nodes?.getNode?.(nodeId);
  if (node) return node.active !== false;
  const definition = getFlowConfig(RED)?.find((item) => item?.id === nodeId);
  return definition?.type === 'debug' && definition.active !== false;
}

function sameSet(left, right) {
  return left.size === right.size && [...left].every((value) => right.has(value));
}

function delay(milliseconds, signal) {
  return new Promise((resolve) => {
    const finish = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', finish);
      resolve();
    };
    if (signal?.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(finish, milliseconds);
    timer.unref?.();
    signal?.addEventListener('abort', finish, { once: true });
  });
}

module.exports = {
  start,
  startMaster,
  clearUnviewedQueues,
  startWorker,
  readDebugEvents,
  parseStreamRecord,
  getSoftLimit,
  makeHeartbeat,
  installCatchErrorHook,
  getFlowConfig,
  getFlowRevision,
  isMasterNodeActive,
  ACTIVE_SCRIPT,
  ACTIVE_READ_SCRIPT
};
