'use strict';

const fs = require('node:fs');
const path = require('node:path');

const root = path.resolve(__dirname, '..');
const spec = fs.readFileSync(path.join(root, 'docs/spec.md'), 'utf8');
const ids = new Set(spec.match(/\bCDB-[A-Z]+-\d+\b/g));
const sources = [];

function walk(directory) {
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    if (['node_modules', '.git'].includes(entry.name)) continue;
    const fullPath = path.join(directory, entry.name);
    if (entry.isDirectory()) walk(fullPath);
    else if (/\.(js|md|html)$/.test(entry.name)) sources.push(fullPath);
  }
}

walk(root);
const unknown = new Set();
for (const file of sources) {
  const contents = fs.readFileSync(file, 'utf8');
  for (const id of contents.match(/\bCDB-[A-Z]+-\d+\b/g) || []) {
    if (!ids.has(id)) unknown.add(id);
  }
}
for (const id of unknown) console.error(`unknown requirement ID: ${id}`);
if (unknown.size) process.exit(1);
console.log(`requirements check: ${ids.size} IDs in spec`);
