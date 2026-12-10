'use strict';

function isNodeId(value) {
  return typeof value === 'string' && /^[A-Za-z0-9_.-]{1,128}$/.test(value);
}

function createKeys(instance) {
  if (typeof instance !== 'string' || !/^[A-Za-z0-9_.-]{1,64}$/.test(instance)) {
    throw new TypeError('instance must be 1-64 letters, digits, dots, underscores, or hyphens');
  }
  const base = `rk:cdbg:{${instance}}`;
  return Object.freeze({
    base,
    active: `${base}:active`,
    activeTokens: `${base}:active:tokens`,
    activeVersion: `${base}:active:version`,
    activeChanged: `${base}:active:changed`,
    viewers: `${base}:viewers`,
    eventPattern: `${base}:events:*`,
    events(nodeId) {
      if (!isNodeId(nodeId)) {
        throw new TypeError('nodeId must be a Node-RED node id');
      }
      return `${base}:events:${nodeId}`;
    },
    pod(pod) {
      if (typeof pod !== 'string' || !pod.trim()) throw new TypeError('pod name is required');
      return `${base}:pod:${Buffer.from(pod).toString('base64url')}`;
    },
    podPattern: `${base}:pod:*`,
    status(pod) {
      if (typeof pod !== 'string' || !pod.trim()) throw new TypeError('pod name is required');
      return `${base}:status:${Buffer.from(pod).toString('base64url')}`;
    },
    statusPattern: `${base}:status:*`,
    logs(pod) {
      if (typeof pod !== 'string' || !pod.trim()) throw new TypeError('pod name is required');
      return `${base}:logs:${Buffer.from(pod).toString('base64url')}`;
    },
    logsPattern: `${base}:logs:*`
  });
}

module.exports = { createKeys, isNodeId };
