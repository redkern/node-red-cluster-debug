'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { isExplicitlyEnabled, loadConfig, parseRedisUrl, parseEncryptKey, parseHeat } = require('../../lib/config.js');

test('CDB-CFG-0 requires explicit true and gives a non-empty environment value priority', () => {
  assert.equal(isExplicitlyEnabled({ settings: {} }, {}), false);
  assert.equal(isExplicitlyEnabled({ settings: { redkernCdbgEnabled: true } }, {}), true);
  assert.equal(isExplicitlyEnabled({ settings: { redkernCdbgEnabled: true } }, { REDKERN_CDBG_ENABLED: 'false' }), false);
  assert.equal(isExplicitlyEnabled({ settings: {} }, { REDKERN_CDBG_ENABLED: 'true' }), true);
  assert.equal(isExplicitlyEnabled({ settings: {} }, { REDKERN_CDBG_ENABLED: '1' }), false);
});

test('CDB-CFG-1 parses Redis URL TLS, credentials and database without exposing the source URL', () => {
  assert.deepEqual(parseRedisUrl('rediss://user:p%40ss@redis.example:6380/4'), {
    host: 'redis.example',
    port: 6380,
    db: 4,
    username: 'user',
    password: 'p@ss',
    tls: { rejectUnauthorized: true }
  });
  assert.deepEqual(parseRedisUrl('redis://redis.example'), { host: 'redis.example', port: 6379, db: 0 });
  assert.throws(() => parseRedisUrl('http://redis.example'), /redis:\/\/ or rediss:\/\//);
  assert.throws(() => parseRedisUrl('redis://redis.example/not-a-db'), /database path/);
});

test('CDB-SEC-2 accepts only 32-byte encryption keys', () => {
  const bytes = Buffer.alloc(32, 7);
  assert.deepEqual(parseEncryptKey(bytes.toString('base64')), bytes);
  assert.deepEqual(parseEncryptKey(bytes.toString('hex')), bytes);
  assert.equal(parseEncryptKey(''), null);
  assert.throws(() => parseEncryptKey('short'), /32-byte/);
});

test('settings.js names configure the enabled palette without weakening the explicit gate', () => {
  const result = loadConfig({
    settings: {
      redkernCdbgEnabled: true,
      redkernClusterDebugInstance: 'orders',
      redkernClusterDebugRedisUrl: 'redis://redis.local:6379/2',
      redkernClusterDebugRole: 'master',
      adminAuth: { type: 'credentials' }
    }
  }, {});
  assert.equal(result.config.role, 'master');
  assert.equal(result.config.instance, 'orders');
  assert.equal(result.config.redis.db, 2);
  assert.deepEqual(result.config.heat, [100, 1000]);
  assert.deepEqual(result.config.softLimits, { softMaxNodes: 10, softMaxRate: 5000 });
});

test('CDB-MNY-9 soft limits accept non-negative safe integers on the master only', () => {
  const RED = { settings: {
    redkernCdbgEnabled: true, redkernClusterDebugInstance: 'orders',
    redkernClusterDebugRedisUrl: 'redis://redis.local', redkernClusterDebugRole: 'master',
    redkernClusterDebugSoftMaxNodes: 3, redkernClusterDebugSoftMaxRate: 20
  } };
  assert.deepEqual(loadConfig(RED, {}).config.softLimits, { softMaxNodes: 3, softMaxRate: 20 });
  assert.deepEqual(loadConfig(RED, { REDKERN_CDBG_SOFT_MAX_NODES: '0',
    REDKERN_CDBG_SOFT_MAX_RATE: '12' }).config.softLimits, { softMaxNodes: 0, softMaxRate: 12 });
  for (const value of ['-1', '1.2', 'invalid', '9007199254740992']) {
    assert.match(loadConfig(RED, { REDKERN_CDBG_SOFT_MAX_RATE: value }).error, /REDKERN_CDBG_SOFT_MAX_RATE/);
  }
  RED.settings.redkernClusterDebugRole = 'worker';
  assert.ok(loadConfig(RED, { REDKERN_CDBG_SOFT_MAX_RATE: 'invalid' }).config);
});

test('CDB-MNY-5 heat thresholds are ordered integers and are read only by the master', () => {
  assert.deepEqual(parseHeat(' 20, 200 '), [20, 200]);
  for (const value of ['2,2', '2,1', '-1,2', '1,2,3', '1.5,2', '1,9007199254740992']) {
    assert.throws(() => parseHeat(value), /REDKERN_CDBG_HEAT/);
  }
  const RED = { settings: {
    redkernCdbgEnabled: true, redkernClusterDebugInstance: 'orders',
    redkernClusterDebugRedisUrl: 'redis://redis.local',
    redkernClusterDebugRole: 'master', redkernClusterDebugHeat: '10,20'
  } };
  assert.deepEqual(loadConfig(RED, {}).config.heat, [10, 20]);
  assert.deepEqual(loadConfig(RED, { REDKERN_CDBG_HEAT: '30,40' }).config.heat, [30, 40]);
  assert.match(loadConfig(RED, { REDKERN_CDBG_HEAT: 'invalid' }).error, /REDKERN_CDBG_HEAT/);
  RED.settings.redkernClusterDebugHeat = 0;
  assert.match(loadConfig(RED, {}).error, /REDKERN_CDBG_HEAT/);
  RED.settings.redkernClusterDebugRole = 'worker';
  assert.ok(loadConfig(RED, { REDKERN_CDBG_HEAT: 'invalid' }).config);
});
