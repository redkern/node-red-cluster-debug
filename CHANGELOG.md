# Changelog

## 1.0.0-alpha.3

- Capture errors handled by Catch nodes from their validated error envelope without reading the message payload.
- Preserve secret redaction for Catch error text on the master and workers.

## 1.0.0-alpha.2

- Wake the master debug stream reader during shutdown so runtime cleanup completes reliably.

## 1.0.0-alpha.1

- Add opt-in master/worker runtime configuration.
- Synchronize active debug-node IDs through expiring Redis state.
- Relay worker debug output into the master's core Debug comms channel.
- Add worker heartbeats and a localized CLUSTER sidebar.
- Support optional AES-256-GCM encryption and redact credential-like values.
- Report the active flow revision in heartbeats.
- Preserve buffered loss notifications until Redis active state is restored after reconnect, within the same viewer lease.
- Republish active debug-node state when Redis reconnects.
- Restore the deployed debug-node state on workers when the master lease expires.
- Load English and Ukrainian sidebar translations through Node-RED's plugin catalog.
- Match core debug behavior by ignoring a debug node's own status messages.
- Log individual Redis pipeline command failures while retaining loss notifications for retry.
- Preserve debug streams if an editor reconnects while no-viewer cleanup is in progress.
- Close already-created Redis clients when plugin startup fails.
- Exclude loss notifications from the worker's published-message count.
- Limit worker heartbeat counts to the preceding 60 seconds.
- Add a localized per-node CLUSTER view with bounded previews and source-pod labels.
- Add accessible per-node canvas heat badges and master-side rolling message counts.
- Add a confirmed, undoable instance-wide Disable all action using Node-RED's debug permissions.
- Warn on configurable soft limits and offer an explicit, undoable action to disable up to three noisiest nodes.
- Warn at master startup and in CLUSTER that automatic debug-node shutoff is not yet available.
- Mirror bounded, redacted node status changes per pod while viewers are active, with a CLUSTER status view.
- Show observed node warnings and log-handler errors by pod, with filtering and node navigation; errors handled by Catch remain unavailable.
- Isolate status records by viewer lease, including rapid expiry and reconnection.
- Isolate debug records and loss notifications by viewer lease, including buffered and in-flight writes.
- Reject buffered and in-flight debug records from earlier node activations after a disable/re-enable.
- Support legacy Node-RED node IDs containing dots and validate incoming status record limits.
- Distinguish a debug node named `__none__` from the Redis empty-active-set marker.
- Add an isolated throughput benchmark for the 1,000 message/s budget.
- Verify each benchmark relay record's sequence and content, not just the Redis stream length.
- Close plugin resources when Node-RED removes the plugin from the palette.
- Recover active nodes on a late plugin load and report flow comparison as unavailable until the revision is known.
