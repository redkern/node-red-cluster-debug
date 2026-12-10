'use strict';

const MAX_RECORDS = 10000;
const MAX_BYTES = 16 * 1024 * 1024;
const FLUSH_SCRIPT = `
local member = ARGV[1] == '__none__' and '!__none__' or ARGV[1]
if redis.call('EXISTS', KEYS[2]) == 0 or redis.call('GET', KEYS[3]) ~= ARGV[3] or
   redis.call('SISMEMBER', KEYS[2], member) == 0 or redis.call('HGET', KEYS[4], ARGV[1]) ~= ARGV[4] then
  return 0
end
local count = tonumber(ARGV[2])
local index = 5
for i = 1, count do
  redis.call('XADD', KEYS[1], 'MAXLEN', '~', 10000, '*', 'ts', ARGV[index], 'record', ARGV[index + 1])
  index = index + 2
end
redis.call('PEXPIRE', KEYS[1], 300000)
return count
`;

class EventBuffer {
  constructor({ maxRecords = MAX_RECORDS, maxBytes = MAX_BYTES } = {}) {
    if (!Number.isSafeInteger(maxRecords) || maxRecords < 1 || !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
      throw new TypeError('buffer limits must be positive safe integers');
    }
    this.maxRecords = maxRecords;
    this.maxBytes = maxBytes;
    this.records = new Map();
    this.dropped = new Map();
    this.count = 0;
    this.bytes = 0;
  }

  push(nodeId, record, timestamp = Date.now()) {
    const serialized = JSON.stringify(record);
    const size = Buffer.byteLength(serialized);
    if (this.count >= this.maxRecords || this.bytes + size > this.maxBytes) {
      this.dropped.set(nodeId, (this.dropped.get(nodeId) || 0) + 1);
      return false;
    }
    const list = this.records.get(nodeId) || [];
    list.push({ record: serialized, timestamp, size, activation: record.activation });
    this.records.set(nodeId, list);
    this.count++;
    this.bytes += size;
    return true;
  }

  clearNode(nodeId) {
    const list = this.records.get(nodeId) || [];
    for (const item of list) {
      this.count--;
      this.bytes -= item.size;
    }
    this.records.delete(nodeId);
    this.dropped.delete(nodeId);
  }

  noteDropped(nodeId, count) {
    if (!Number.isSafeInteger(count) || count < 1) return;
    this.dropped.set(nodeId, (this.dropped.get(nodeId) || 0) + count);
  }

  take() {
    const batches = this.records;
    const dropped = this.dropped;
    this.records = new Map();
    this.dropped = new Map();
    this.count = 0;
    this.bytes = 0;
    return { batches, dropped };
  }

  get size() {
    return this.count;
  }

  get byteLength() {
    return this.bytes;
  }

  nodeIds() {
    return new Set([...this.records.keys(), ...this.dropped.keys()]);
  }
}

async function flushBuffer(client, buffer, keys, onPublished, onDropped, pod, lease, tokens, isCurrent = () => true) {
  if (typeof lease !== 'string' || !lease) throw new TypeError('viewer lease is required');
  const { batches, dropped } = buffer.take();
  if (batches.size === 0 && dropped.size === 0) return { published: 0, dropped: 0 };
  const pipeline = client.pipeline();
  const operations = [];
  let recordCount = 0;
  for (const [nodeId, records] of batches) {
    const activation = tokens.get(nodeId);
    const currentRecords = records.filter((item) => activation && item.activation === activation);
    if (!currentRecords.length) continue;
    const args = [nodeId, String(currentRecords.length), lease, activation];
    for (const item of currentRecords) args.push(String(item.timestamp), item.record);
    pipeline.eval(FLUSH_SCRIPT, 4, keys.events(nodeId), keys.active, keys.viewers, keys.activeTokens, ...args);
    operations.push({ nodeId, count: currentRecords.length, warning: false });
    recordCount += currentRecords.length;
  }
  for (const [nodeId, count] of dropped) {
    const activation = tokens.get(nodeId);
    if (!activation) continue;
    const warning = JSON.stringify({ kind: 'dropped', nodeId, pod, count, lease, activation, timestamp: Date.now() });
    pipeline.eval(FLUSH_SCRIPT, 4, keys.events(nodeId), keys.active, keys.viewers, keys.activeTokens, nodeId, '1', lease, activation, String(Date.now()), warning);
    operations.push({ nodeId, count, warning: true });
  }

  let results;
  try {
    results = await pipeline.exec();
  } catch (error) {
    for (const operation of operations) {
      if (isCurrent(operation.nodeId)) buffer.noteDropped(operation.nodeId, operation.count);
    }
    onDropped(recordCount, error);
    return { published: 0, dropped: recordCount };
  }
  let published = 0;
  let droppedCount = 0;
  let pipelineError;
  for (let index = 0; index < operations.length; index++) {
    const operation = operations[index];
    const result = results?.[index];
    if (!result || result[0]) {
      pipelineError ||= result?.[0] || new Error('Redis pipeline returned no result');
      if (isCurrent(operation.nodeId)) buffer.noteDropped(operation.nodeId, operation.count);
      if (!operation.warning) droppedCount += operation.count;
      continue;
    }
    if (!operation.warning) published += Number(result[1]) || 0;
  }
  if (published) onPublished(published);
  if (droppedCount || pipelineError) onDropped(droppedCount, pipelineError);
  return { published, dropped: droppedCount };
}

module.exports = { EventBuffer, flushBuffer, FLUSH_SCRIPT, MAX_RECORDS, MAX_BYTES };
