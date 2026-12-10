'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

class Element {
  constructor(markup) {
    this.markup = markup;
    this.children = [];
    this.attributes = {};
    this.handlers = {};
    this.value = '';
  }
  appendTo(parent) { parent.children.push(this); return this; }
  append(child) { this.children.push(child); return this; }
  empty() { this.children = []; return this; }
  text(value) { this.value = String(value); return this; }
  val(value) { if (arguments.length === 0) return this.value; this.value = String(value); return this; }
  attr(name, value) { this.attributes[name] = value; return this; }
  toggleClass() { return this; }
  hide() { this.visible = false; return this; }
  toggle(value) { this.visible = Boolean(value); return this; }
  on(event, handler) { this.handlers[event] = handler; return this; }
  findClass(name) {
    return [
      ...(this.markup.includes(`class="${name}`) ? [this] : []),
      ...this.children.flatMap((child) => child.findClass(name))
    ];
  }
}

class SvgElement {
  constructor(name) { this.name = name; this.attributes = {}; this.children = []; this.handlers = {}; this.isConnected = true; }
  setAttribute(name, value) { this.attributes[name] = value; }
  appendChild(child) { this.children.push(child); }
  addEventListener(name, handler) { this.handlers[name] = handler; }
}

function withSoftLimits(snapshot) {
  if (!Array.isArray(snapshot.debugNodes)) return snapshot;
  const nodeLimit = snapshot.softLimit?.nodeLimit ?? 10;
  const rateLimit = snapshot.softLimit?.rateLimit ?? 5000;
  const rate = snapshot.debugNodes.reduce((sum, node) => sum + node.messagesPerMinute, 0);
  return { logs: [], logsTruncated: false, ...snapshot, softLimit: {
    active: snapshot.debugNodes.length > nodeLimit || rate > rateLimit,
    nodes: snapshot.debugNodes.length, rate, nodeLimit, rateLimit,
    noisiest: [...snapshot.debugNodes].sort((a, b) => b.messagesPerMinute - a.messagesPerMinute || a.id.localeCompare(b.id))
      .slice(0, 3).map((node) => node.id)
  } };
}

test('CDB-MNY-1 groups eight nodes, bounds previews, expires counts, and resets on reactivation', () => {
  const html = fs.readFileSync(path.join(__dirname, '../../plugin.html'), 'utf8');
  const script = html.match(/<script type="text\/javascript">([\s\S]*?)<\/script>/)[1];
  const nodes = Array.from({ length: 8 }, (_, index) => ({
    id: `node-${index}`, name: `Node ${index}`, activation: `activation-${index}`, messagesPerMinute: 0
  }));
  let snapshot = { role: 'master', masterPod: 'master', pods: [], debugNodes: nodes, heat: [100, 1000], nodeStatuses: [] };
  let tab;
  let annotation;
  let visibleTab;
  let revealedNode;
  let unregistered;
  let subscriber;
  let unloaded;
  let selection = [];
  const eventHandlers = new Map();
  const timeouts = new Map();
  let now = 1000;
  const done = (value) => ({
    done(callback) { callback(value); return this; },
    fail() { return this; },
    always(callback) { callback(); return this; }
  });
  const $ = (markup) => new Element(markup);
  $.getJSON = () => done(withSoftLimits(snapshot));
  $.ajax = () => done({});
  const RED = {
    _(key, args) {
      if (args?.flows) return args.flows;
      return args?.count === undefined ? key.split('.').at(-1) : `count=${args.count}`;
    },
    plugins: { registerPlugin(_id, plugin) { plugin.onadd(); } },
    nodes: { node(id) { return nodes.some((node) => node.id === id) ? { id, type: 'debug', z: 'tab', name: id } : undefined; } },
    events: { on(name, callback) { eventHandlers.set(name, callback); }, off(name) { eventHandlers.delete(name); } },
    workspaces: { active() { return 'tab'; } },
    sidebar: { addTab(value) { tab = value; }, show(id) { visibleTab = id; } },
    user: { hasPermission() { return true; } },
    view: {
      annotations: {
        register(id, options) { assert.equal(id, 'redkern-cdbg-heat'); annotation = options; },
        unregister(id) { unregistered = id; }
      },
      redraw() {},
      reveal(id) { revealedNode = id; },
      selection() { return { nodes: selection }; }
    },
    comms: {
      subscribe(topic, callback) { assert.equal(topic, 'debug'); subscriber = callback; },
      unsubscribe(topic, callback) { assert.equal(topic, 'debug'); assert.equal(callback, subscriber); subscriber = null; }
    },
    notify() {}
  };
  vm.runInNewContext(script, {
    RED, $, Map, Set,
    document: { createElementNS(_ns, name) { return new SvgElement(name); } },
    performance: { now: () => now },
    window: { addEventListener(_name, callback) { unloaded = callback; } },
    setInterval() { return 1; }, clearInterval() {},
    setTimeout(callback, delay) { timeouts.set(delay, callback); return delay; }, clearTimeout() {}
  });

  const buttons = tab.content.findClass('red-ui-button red-ui-button-small');
  const autoOffWarning = tab.content.findClass('redkern-cdbg-auto-off-warning')[0];
  assert.equal(autoOffWarning.visible, true);
  assert.equal(autoOffWarning.value, 'autoOffUnavailable');
  snapshot = { ...snapshot, pods: [
    { pod: 'unknown', flowComparisonKnown: false },
    { pod: 'different', flowComparisonKnown: true, flowsDiffer: true },
    { pod: 'matching', flowComparisonKnown: true, flowsDiffer: false }
  ] };
  buttons[0].handlers.click();
  assert.deepEqual(tab.content.findClass('redkern-cdbg-meta').map((item) => item.value),
    ['flowsUnknown', 'flowsDiffer', 'flowsMatch']);
  const editorNode = { id: 'node-0', type: 'debug' };
  assert.equal(annotation.filter(editorNode), true);
  assert.equal(annotation.filter({ type: 'inject' }), false);
  let badge = annotation.element(editorNode);
  assert.equal(badge.children[1].textContent, '○ 0');
  snapshot = { ...snapshot, debugNodes: nodes.map((node) =>
    node.id === 'node-0' ? { ...node, messagesPerMinute: 100 } : node) };
  buttons[0].handlers.click();
  assert.equal(badge.children[1].textContent, '▲ 100');
  snapshot = { ...snapshot, debugNodes: nodes.map((node) =>
    node.id === 'node-0' ? { ...node, messagesPerMinute: 1000 } : node) };
  buttons[0].handlers.click();
  assert.equal(badge.children[1].textContent, '! 1000');
  badge.handlers.keydown({ type: 'keydown', key: 'Enter', preventDefault() {}, stopPropagation() {} });
  assert.equal(visibleTab, 'redkern-cluster-debug');
  assert.equal(tab.content.findClass('redkern-cdbg-group').length, 1);
  tab.content.findClass('red-ui-button redkern-cdbg-filter-clear')[0].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-group').length, 8);
  buttons[2].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-group').length, 8);
  const firstButton = tab.content.findClass('redkern-cdbg-group')[0].children[0];
  for (let index = 0; index < 110; index++) {
    subscriber('debug', { id: 'node-0', msg: `value-${index}`, redkernCdbgPod: 'worker-1' });
  }
  subscriber('debug', { id: 'node-1', msg: '<script>unsafe</script>' });
  subscriber('debug', { id: 'node-0', msg: 'warning', level: 30 });
  subscriber('debug', { id: 'node-0', msg: 'dropped', redkernCdbgKind: 'dropped' });
  snapshot = { ...snapshot, debugNodes: nodes.map((node) =>
    node.id === 'node-0' ? { ...node, messagesPerMinute: 110 } : node) };
  buttons[0].handlers.click();
  timeouts.get(250)();

  let groups = tab.content.findClass('redkern-cdbg-group');
  assert.equal(groups[0].children[0], firstButton);
  assert.match(groups[0].children[0].value, /count=110/);
  assert.equal(groups[0].findClass('redkern-cdbg-entry').length, 5);
  assert.equal(groups[0].findClass('redkern-cdbg-entry')[0].children[0].value, 'worker-1');
  assert.equal(groups[1].findClass('redkern-cdbg-entry')[0].children[0].value, 'master');
  assert.equal(groups[1].findClass('redkern-cdbg-entry')[0].children[1].value, '<script>unsafe</script>');
  groups[0].children[0].handlers.click();
  groups = tab.content.findClass('redkern-cdbg-group');
  const entries = groups[0].findClass('redkern-cdbg-entry');
  assert.equal(entries.length, 100);
  assert.equal(entries[0].children[1].value, 'value-109');
  assert.equal(entries[99].children[1].value, 'value-10');

  now += 60000;
  snapshot = { ...snapshot, debugNodes: nodes };
  buttons[0].handlers.click();
  groups[0].children[0].handlers.click();
  groups = tab.content.findClass('redkern-cdbg-group');
  assert.match(groups[0].children[0].value, /count=0/);
  snapshot = { ...snapshot, debugNodes: nodes.map((node) =>
    node.id === 'node-0' ? { ...node, activation: 'new-activation' } : node) };
  buttons[0].handlers.click();
  groups = tab.content.findClass('redkern-cdbg-group');
  assert.equal(groups[0].findClass('redkern-cdbg-entry').length, 0);
  assert.equal(groups[1].findClass('redkern-cdbg-entry').length, 1);
  snapshot = { ...snapshot, debugNodes: snapshot.debugNodes.filter((node) => node.id !== 'node-7') };
  buttons[0].handlers.click();
  subscriber('debug', { id: 'node-7', msg: 'first-after-enable', redkernCdbgPod: 'worker-2' });
  timeouts.get(200)();
  snapshot = { ...snapshot, debugNodes: [...snapshot.debugNodes, { ...nodes[7], activation: 'new-node-7', messagesPerMinute: 1 }] };
  buttons[0].handlers.click();
  groups = tab.content.findClass('redkern-cdbg-group');
  assert.match(groups[7].children[0].value, /count=1/);
  assert.equal(groups[7].findClass('redkern-cdbg-entry')[0].children[1].value, 'first-after-enable');
  const requests = [];
  $.getJSON = () => {
    const request = {
      done(callback) { this.success = callback; return this; },
      fail(callback) { this.failure = callback; return this; },
      always(callback) { this.complete = callback; return this; }
    };
    requests.push(request);
    return request;
  };
  buttons[0].handlers.click();
  buttons[0].handlers.click();
  requests[0].success(withSoftLimits({ ...snapshot, debugNodes: [] }));
  requests[0].complete();
  assert.equal(requests.length, 2);
  assert.equal(tab.content.findClass('redkern-cdbg-group').length, 8);
  requests[1].success(withSoftLimits(snapshot));
  requests[1].complete();
  assert.equal(tab.content.findClass('redkern-cdbg-group')[7].findClass('redkern-cdbg-entry').length, 1);
  $.getJSON = () => done(withSoftLimits(snapshot));
  snapshot = { ...snapshot, nodeStatuses: [
    { id: 'node-0', pod: 'master', status: { fill: 'green', text: 'ok' } },
    { id: 'node-0', pod: 'worker', status: { fill: 'red', text: '<unsafe>' } },
    { id: 'node-1', pod: 'master', status: { text: 'same' } },
    { id: 'node-1', pod: 'worker', status: { text: 'same' } }
  ] };
  buttons[0].handlers.click();
  tab.content.findClass('red-ui-button redkern-cdbg-status-mode')[0].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-group').length, 1);
  assert.equal(tab.content.findClass('redkern-cdbg-entry')[1].value, 'worker · red · <unsafe>');
  selection = [{ id: 'node-1' }];
  eventHandlers.get('view:selection-changed')();
  assert.equal(tab.content.findClass('redkern-cdbg-entry').length, 2);
  assert.equal(tab.content.findClass('redkern-cdbg-group')[0].children[0].value, 'node-1');
  snapshot = { ...snapshot, logs: [
    { id: 'node-0', pod: 'worker1', level: 'warn', timestamp: 1, text: '<unsafe>' },
    { id: 'node-1', pod: 'master', level: 'error', timestamp: 2, text: 'local' }
  ] };
  buttons[0].handlers.click();
  tab.content.findClass('red-ui-button redkern-cdbg-log-mode')[0].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-message')[0].value, 'logsLimitation');
  let logs = tab.content.findClass('redkern-cdbg-entry');
  assert.equal(logs.length, 2);
  assert.equal(logs[0].children[2].value, '<unsafe>');
  logs[0].children[0].handlers.click();
  assert.equal(revealedNode, 'node-0');
  const logFilter = tab.content.findClass('redkern-cdbg-log-filter')[0];
  logFilter.handlers.input({ target: { value: 'WORKER' } });
  logs = tab.content.findClass('redkern-cdbg-entry');
  assert.equal(logs.length, 1);
  assert.equal(logs[0].children[2].value, '<unsafe>');
  buttons[0].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-log-filter')[0], logFilter);
  snapshot = { ...snapshot, logsTruncated: true };
  buttons[0].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-message')[0].value, 'logsTruncated');
  snapshot = { role: 'master', pods: [] };
  buttons[0].handlers.click();
  assert.equal(tab.content.findClass('redkern-cdbg-message')[0].value, 'loadFailed');
  assert.equal(autoOffWarning.visible, false);
  unloaded();
  assert.equal(subscriber, null);
  assert.equal(unregistered, 'redkern-cdbg-heat');
  assert.equal(eventHandlers.size, 0);
});

test('Disable all requires confirmation and debug.write, uses core bulk API, and supports undo', () => {
  const html = fs.readFileSync(path.join(__dirname, '../../plugin.html'), 'utf8');
  const script = html.match(/<script type="text\/javascript">([\s\S]*?)<\/script>/)[1];
  const editorNodes = Array.from({ length: 8 }, (_, index) => ({
    id: `node-${index}`, type: 'debug', active: true, changed: false
  }));
  const entries = editorNodes.map((node) => ({ id: node.id, name: node.id, messagesPerMinute: 0 }));
  let snapshot = { role: 'master', debugNodes: entries, heat: [100, 1000], pods: [], nodeStatuses: [] };
  let tab;
  let confirmation;
  let history;
  let canWrite = true;
  let rejectChange = false;
  let dirty = false;
  const requests = [];
  const notifications = [];
  const done = (value) => ({
    done(callback) { callback(value); return this; },
    fail() { return this; },
    always(callback) { callback(); return this; }
  });
  const $ = (markup) => new Element(markup);
  $.getJSON = () => done(withSoftLimits(snapshot));
  $.ajax = (options) => {
    if (options.url.startsWith('debug/')) {
      requests.push(options);
      if (rejectChange) return {
        done() { return this; },
        fail(callback) { callback({ status: 403 }); return this; }
      };
      snapshot = { ...snapshot, debugNodes: options.url === 'debug/disable' ? [] : entries };
    }
    return done({});
  };
  const RED = {
    _(key, args) { return args?.count === undefined ? key.split('.').at(-1) : `count=${args.count}`; },
    plugins: { registerPlugin(_id, plugin) { plugin.onadd(); } },
    nodes: {
      node(id) { return editorNodes.find((node) => node.id === id); },
      dirty(value) { if (value !== undefined) dirty = value; return dirty; }
    },
    user: { hasPermission(permission) { assert.equal(permission, 'debug.write'); return canWrite; } },
    events: { on() {}, off() {} },
    workspaces: { active() { return 'tab'; } },
    history: { push(value) { history = value; } },
    sidebar: { addTab(value) { tab = value; }, show() {} },
    view: { annotations: { register() {}, unregister() {} }, redraw() {}, selection() { return { nodes: [] }; } },
    comms: { subscribe() {}, unsubscribe() {} },
    notify(message, options) {
      if (typeof options === 'object') confirmation = { message, ...options };
      else notifications.push({ message, type: options });
      return { close() {} };
    }
  };
  vm.runInNewContext(script, {
    RED, $, Map, Set,
    document: { createElementNS(_ns, name) { return new SvgElement(name); } },
    performance: { now: () => 0 },
    window: { addEventListener() {} },
    setInterval() { return 1; }, clearInterval() {},
    setTimeout() { return 1; }, clearTimeout() {}
  });
  const button = tab.content.findClass('red-ui-button redkern-cdbg-disable-all')[0];
  canWrite = false;
  button.handlers.click();
  assert.equal(confirmation, undefined);
  canWrite = true;
  button.handlers.click();
  assert.equal(confirmation.message, 'count=8');
  confirmation.buttons[0].click();
  assert.equal(requests.length, 0);
  button.handlers.click();
  confirmation.buttons[1].click();
  assert.equal(requests.length, 1);
  assert.equal(requests[0].url, 'debug/disable');
  assert.deepEqual(Array.from(requests[0].data.nodes), editorNodes.map((node) => node.id));
  assert.ok(editorNodes.every((node) => node.active === false && node.changed));
  assert.equal(history.events.length, 8);
  for (const event of history.events) event.node.active = event.changes.active;
  history.callback();
  assert.equal(requests[1].url, 'debug/enable');
  assert.deepEqual(Array.from(requests[1].data.nodes), editorNodes.map((node) => node.id));
  for (const node of editorNodes) node.active = false;
  history.callback();
  assert.equal(requests[2].url, 'debug/disable');
  for (const node of editorNodes) node.active = true;
  history.callback();
  rejectChange = true;
  button.handlers.click();
  confirmation.buttons[1].click();
  assert.ok(editorNodes.every((node) => node.active === true));
  assert.deepEqual(notifications, [{ message: 'disableAllFailed', type: 'error' }]);

  rejectChange = false;
  snapshot = { ...snapshot, debugNodes: entries.map((entry, index) => ({ ...entry, messagesPerMinute: index })),
    softLimit: { nodeLimit: 2, rateLimit: 5000 } };
  tab.content.findClass('red-ui-button red-ui-button-small')[0].handlers.click();
  const warning = tab.content.findClass('redkern-cdbg-soft-limit')[0];
  const softButton = tab.content.findClass('red-ui-button redkern-cdbg-disable-noisiest')[0];
  assert.equal(warning.visible, true);
  const before = requests.length;
  canWrite = false;
  tab.content.findClass('red-ui-button red-ui-button-small')[0].handlers.click();
  assert.equal(warning.visible, true);
  assert.equal(softButton.visible, false);
  softButton.handlers.click();
  assert.equal(requests.length, before);
  canWrite = true;
  tab.content.findClass('red-ui-button red-ui-button-small')[0].handlers.click();
  assert.equal(softButton.visible, true);
  snapshot.debugNodes[0].messagesPerMinute = 99;
  softButton.handlers.click();
  assert.equal(requests.length, before + 1);
  assert.deepEqual(Array.from(requests.at(-1).data.nodes), ['node-0', 'node-7', 'node-6']);
  assert.equal(history.events.length, 3);
});
