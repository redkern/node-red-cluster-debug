'use strict';

const kit = require('@redkern/node-red-kit');

const SETTINGS_TYPE = 'redkern-cluster-debug';

function isExplicitlyEnabled(RED, env = process.env) {
  const value = env.REDKERN_CDBG_ENABLED;
  if (typeof value === 'string' && value.trim() !== '') return value === 'true';
  return RED.settings?.redkernCdbgEnabled === true;
}

function loadConfig(RED, env = process.env) {
  const palette = kit.init(RED, {
    domain: 'cdbg',
    settingsType: SETTINGS_TYPE,
    enabledByDefault: false,
    params: {},
    redact: ['password', 'token', 'secret', 'credentials']
  });

  const schema = {
    role: { type: 'enum', values: ['master', 'worker'], default: 'worker' },
    instance: { type: 'str', required: true },
    redisUrl: { type: 'str', required: true },
    pod: { type: 'str', default: env.POD_NAME || env.HOSTNAME || 'unknown' },
    encryptKey: { type: 'str', default: '' }
  };
  const settings = kit.readSettings(RED, SETTINGS_TYPE, schema);
  const values = {};
  for (const [field, definition] of Object.entries(schema)) {
    const envName = `REDKERN_CDBG_${field.replace(/[A-Z]/g, (letter) => `_${letter}`).toUpperCase()}`;
    const envValue = env[envName];
    const settingValue = settings[field];
    values[field] = typeof envValue === 'string' && envValue.trim() !== ''
      ? envValue
      : settingValue !== undefined && settingValue !== null && settingValue !== ''
        ? settingValue
        : definition.default;
  }
  const parsed = kit.parseConfig(values, schema);
  if (!parsed.ok) return { palette, config: null, error: parsed.errors.map((issue) => `${issue.field}: ${issue.message}`).join('; ') };

  const config = parsed.value;
  if (!/^[A-Za-z0-9_.-]{1,64}$/.test(config.instance)) {
    return { palette, config: null, error: 'REDKERN_CDBG_INSTANCE is invalid' };
  }
  if (typeof config.pod !== 'string' || !config.pod.trim() || config.pod.length > 200) {
    return { palette, config: null, error: 'REDKERN_CDBG_POD is invalid' };
  }

  try {
    const redis = parseRedisUrl(config.redisUrl);
    const encryptKey = parseEncryptKey(config.encryptKey);
    let heat;
    let softLimits;
    if (config.role === 'master') {
      const heatSetting = kit.readSettings(RED, SETTINGS_TYPE, { heat: { type: 'str', default: '100,1000' } }).heat;
      const value = typeof env.REDKERN_CDBG_HEAT === 'string' && env.REDKERN_CDBG_HEAT.trim()
        ? env.REDKERN_CDBG_HEAT
        : heatSetting === undefined || heatSetting === null || heatSetting === '' ? '100,1000' : heatSetting;
      heat = parseHeat(value);
      const softSettings = kit.readSettings(RED, SETTINGS_TYPE, {
        softMaxNodes: { type: 'int', default: 10 },
        softMaxRate: { type: 'int', default: 5000 }
      });
      softLimits = {};
      for (const [field, envName, fallback] of [
        ['softMaxNodes', 'REDKERN_CDBG_SOFT_MAX_NODES', 10],
        ['softMaxRate', 'REDKERN_CDBG_SOFT_MAX_RATE', 5000]
      ]) {
        const fromEnv = env[envName];
        const fromSettings = softSettings[field];
        const input = typeof fromEnv === 'string' && fromEnv.trim() !== '' ? fromEnv
          : fromSettings === undefined || fromSettings === null || fromSettings === '' ? fallback : fromSettings;
        if (!/^\d+$/.test(String(input)) || !Number.isSafeInteger(Number(input))) {
          throw new TypeError(`${envName} must be a non-negative safe integer`);
        }
        softLimits[field] = Number(input);
      }
    }
    return { palette, config: { ...config, pod: config.pod.trim(), redis, encryptKey,
      ...(heat ? { heat, softLimits } : {}) } };
  } catch (error) {
    return { palette, config: null, error: error.message };
  }
}

function parseHeat(value) {
  if (typeof value !== 'string' || !/^\s*\d+\s*,\s*\d+\s*$/.test(value)) {
    throw new TypeError('REDKERN_CDBG_HEAT must contain two increasing non-negative integers');
  }
  const thresholds = value.split(',').map((item) => Number(item.trim()));
  if (!thresholds.every(Number.isSafeInteger) || thresholds[0] >= thresholds[1]) {
    throw new TypeError('REDKERN_CDBG_HEAT must contain two increasing non-negative integers');
  }
  return thresholds;
}

function parseRedisUrl(value) {
  let url;
  try {
    url = new URL(value);
  } catch {
    throw new TypeError('REDKERN_CDBG_REDIS_URL must be a valid redis:// or rediss:// URL');
  }
  if (!['redis:', 'rediss:'].includes(url.protocol) || !url.hostname || url.search || url.hash) {
    throw new TypeError('REDKERN_CDBG_REDIS_URL must be a redis:// or rediss:// URL without query or fragment');
  }
  const dbPath = url.pathname.replace(/^\/+/, '');
  if (dbPath && !/^\d+$/.test(dbPath)) throw new TypeError('REDKERN_CDBG_REDIS_URL database path must be a non-negative integer');
  const db = dbPath ? Number(dbPath) : 0;
  if (!Number.isSafeInteger(db)) throw new TypeError('REDKERN_CDBG_REDIS_URL database number is invalid');

  return {
    host: url.hostname,
    port: url.port ? Number(url.port) : 6379,
    db,
    ...(url.username ? { username: decodeURIComponent(url.username) } : {}),
    ...(url.password ? { password: decodeURIComponent(url.password) } : {}),
    ...(url.protocol === 'rediss:' ? { tls: { rejectUnauthorized: true } } : {})
  };
}

function parseEncryptKey(value) {
  if (value === '') return null;
  if (typeof value !== 'string') throw new TypeError('REDKERN_CDBG_ENCRYPT_KEY must be a 32-byte base64 or 64-character hex key');
  if (/^[A-Fa-f0-9]{64}$/.test(value)) return Buffer.from(value, 'hex');
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(value)) throw new TypeError('REDKERN_CDBG_ENCRYPT_KEY must be a 32-byte base64 or 64-character hex key');
  const key = Buffer.from(value, 'base64');
  if (key.length !== 32 || key.toString('base64').replace(/=+$/, '') !== value.replace(/=+$/, '')) {
    throw new TypeError('REDKERN_CDBG_ENCRYPT_KEY must be a 32-byte base64 or 64-character hex key');
  }
  return key;
}

module.exports = { isExplicitlyEnabled, loadConfig, parseRedisUrl, parseEncryptKey, parseHeat };
