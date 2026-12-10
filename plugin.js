'use strict';

const pkg = require('./package.json');

module.exports = function startPlugin(RED) {
  let runtime;
  RED.plugins.registerPlugin('redkern-cluster-debug', {
    type: 'redkern-cluster-debug',
    version: pkg.version,
    onremove() {
      if (!runtime?.close) return;
      try {
        return Promise.resolve(runtime.close({ cleanupRedis: false })).catch(reportCleanupError);
      } catch (error) {
        reportCleanupError(error);
      }
    }
  });
  function reportCleanupError(error) {
    RED.log.error(`[redkern:cdbg] CDBG_REMOVE_CLEANUP_FAILED: ${error.message}`);
  }
  runtime = require('./lib/runtime.js').start(RED);
  return runtime;
};
