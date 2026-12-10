'use strict';

const fs = require('node:fs');
const path = require('node:path');

const root = path.resolve(__dirname, '..');
const html = fs.readFileSync(path.join(root, 'plugin.html'), 'utf8');
if (!/<script type="text\/javascript">\s*\(function\s*\(\)\s*\{\s*"use strict";/.test(html)) {
  throw new Error('plugin.html must wrap editor code in a strict-mode IIFE');
}
if (!/RED\.plugins\.registerPlugin\("redkern-cluster-debug"/.test(html)) {
  throw new Error('cluster-debug editor plugin registration is missing');
}
const pluginFile = require(path.join(root, 'package.json'))['node-red'].plugins['redkern-cluster-debug'];
const catalogFile = path.basename(pluginFile).replace(/\.[^.]+$/, '.json');
for (const locale of ['en-US', 'uk']) {
  const file = path.join(root, 'locales', locale, catalogFile);
  const messages = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (!messages.sidebar?.label || !messages.sidebar?.adminAuthRequired || !messages.sidebar?.heartbeatFailed) {
    throw new Error(`${locale} catalog is missing required sidebar messages`);
  }
  for (const field of ['role', 'age', 'flows', 'published', 'dropped', 'version']) {
    if (!messages.sidebar.podInfo?.includes(`__${field}__`)) {
      throw new Error(`${locale} podInfo is missing Node-RED interpolation for ${field}`);
    }
  }
}
console.log('editor check: IIFE and locale catalogs are valid');
