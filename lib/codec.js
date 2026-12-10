'use strict';

const { createCipheriv, createDecipheriv, randomBytes } = require('node:crypto');

const SECRET_FIELDS = new Set([
  'authorization', 'proxyauthorization', 'cookie', 'setcookie', 'credentials'
]);
const SECRET_SUFFIXES = [
  'password', 'passwd', 'passphrase', 'token', 'secret', 'apikey',
  'privatekey', 'authorization', 'cookie'
];

function selectDebugValue(RED, node, config, msg, preparedExpressions) {
  const complete = config?.complete;
  if (config?.targetType === 'jsonata' && typeof complete === 'string' && complete) {
    const cached = preparedExpressions?.get(node.id);
    const prepared = cached?.source === complete
      ? cached.expression
      : RED.util.prepareJSONataExpression(complete, node);
    preparedExpressions?.set(node.id, { source: complete, expression: prepared });
    return new Promise((resolve, reject) => {
      RED.util.evaluateJSONataExpression(prepared, msg, (error, value) => {
        if (error) reject(error);
        else resolve({ value, property: undefined });
      });
    });
  }
  if (complete === 'true') return { value: msg, property: undefined };
  const property = typeof complete === 'string' && complete && complete !== 'false' ? complete : 'payload';
  let value;
  try {
    value = RED.util.getMessageProperty(msg, property);
  } catch {
    value = undefined;
  }
  return { value, property };
}

function createDebugPayload(RED, node, config, msg, maxLength, preparedExpressions) {
  const selected = selectDebugValue(RED, node, config, msg, preparedExpressions);
  const toPayload = ({ value, property }) => redactValue({
    id: node.id,
    z: node.z,
    _alias: node._alias,
    path: node._flow?.path,
    name: config?.name || node.name,
    topic: msg.topic,
    ...(property ? { property } : {}),
    msg: value
  });
  if (selected && typeof selected.then === 'function') {
    return selected.then(toPayload);
  }
  return toPayload(selected);
}

function encodeDebugPayload(RED, payload, maxLength, key) {
  if (typeof RED.util?.encodeObject !== 'function') throw new TypeError('Node-RED encodeObject is unavailable');
  const encoded = RED.util.encodeObject(payload, { maxLength });
  const serialized = JSON.stringify(encoded);
  if (key) return { encrypted: encrypt(serialized, key) };
  return { encoded: serialized };
}

function publishPayload(RED, record, pod, key) {
  let payload;
  if (record.encrypted) {
    if (!key) {
      payload = {
        id: record.nodeId,
        z: record.z,
        name: `${record.name || record.nodeId}${record.flowsDiffer ? ' (flows differ)' : ''} · ${pod}`,
        topic: record.topic,
        msg: 'encrypted'
      };
      const encoded = RED.util.encodeObject(payload, { maxLength: 1000 });
      encoded.redkernCdbgPod = pod;
      RED.comms.publish('debug', encoded);
      return;
    }
    payload = JSON.parse(decrypt(record.encrypted, key));
  } else {
    payload = JSON.parse(record.encoded);
  }
  const sourceName = payload.name || record.name || record.nodeId;
  payload.name = `${sourceName}${record.flowsDiffer ? ' (flows differ)' : ''} · ${pod}`;
  payload.redkernCdbgPod = pod;
  RED.comms.publish('debug', payload);
}

function encrypt(plaintext, key) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, nonce);
  const ciphertext = Buffer.concat([cipher.update(plaintext, 'utf8'), cipher.final()]);
  return Buffer.concat([nonce, cipher.getAuthTag(), ciphertext]).toString('base64');
}

function decrypt(value, key) {
  const encrypted = Buffer.from(value, 'base64');
  if (encrypted.length < 29) throw new TypeError('encrypted debug payload is truncated');
  const decipher = createDecipheriv('aes-256-gcm', key, encrypted.subarray(0, 12));
  decipher.setAuthTag(encrypted.subarray(12, 28));
  return Buffer.concat([decipher.update(encrypted.subarray(28)), decipher.final()]).toString('utf8');
}

function redactValue(value, seen = new WeakMap()) {
  if (typeof value === 'string') return redactText(value);
  if (value === null || typeof value !== 'object') return value;
  if (seen.has(value)) return '[Circular]';
  if (Buffer.isBuffer(value)) return Buffer.from(value);
  if (value instanceof Date) return new Date(value.getTime());
  if (value instanceof Error) {
    const safe = new Error(redactText(value.message));
    seen.set(value, safe);
    safe.name = redactText(value.name);
    if (typeof value.stack === 'string') safe.stack = redactText(value.stack);
    if (Object.hasOwn(value, 'code')) safe.code = redactText(value.code);
    return safe;
  }
  const output = Array.isArray(value) ? [] : {};
  seen.set(value, output);
  for (const key of Object.keys(value)) {
    const normalized = key.replace(/[-_]/g, '').toLowerCase();
    if (SECRET_FIELDS.has(normalized) || SECRET_SUFFIXES.some((suffix) => normalized.endsWith(suffix))) {
      output[key] = '[REDACTED]';
    } else {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (descriptor && Object.hasOwn(descriptor, 'value')) output[key] = redactValue(descriptor.value, seen);
    }
  }
  return output;
}

function redactText(value) {
  return String(value)
    .replace(/((?:password|token|secret|authorization|cookie|private[_-]?key|api[_-]?key)\s*[:=]\s*)([^\s,;]+)/gi, '$1[REDACTED]')
    .replace(/(Bearer\s+)[A-Za-z0-9._~+/=-]+/gi, '$1[REDACTED]');
}

module.exports = {
  createDebugPayload,
  encodeDebugPayload,
  publishPayload,
  encrypt,
  decrypt,
  redactValue,
  selectDebugValue
};
