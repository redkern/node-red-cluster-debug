# @redkern/node-red-cluster-debug

Cluster-wide Node-RED Debug relay for a master editor and Redis-connected workers.

## Alpha.1 scope

This first release implements cluster-wide debug-node activation, worker heartbeats, Redis stream relay into the master's
core Debug panel, bounded/batched worker writes, opt-in configuration, and the CLUSTER sidebar. The sidebar can show
pods or group recent debug messages by enabled node; the core debug button remains the control. Debug records are tagged
with their source pod; flow revisions that differ from the master are marked in the record name. Relayed content can
optionally be encrypted with AES-256-GCM; credential-like fields and bearer tokens are redacted.
Worker debug records and loss notifications belong to the viewer lease under which they were collected; buffered or
in-flight records from an expired lease are discarded rather than delivered to a later viewer. All cluster pods must use
this lease- and activation-aware protocol: a master drops records from older workers that do not include both identifiers.
Records from an earlier activation are discarded when a node is disabled and re-enabled, including delayed async results.

The per-node view keeps up to 100 messages per node in the browser, showing five by default. It observes the existing
Debug channel only after the editor has loaded the active-node snapshot; it is not a server-side history. Newly enabled
nodes trigger an early snapshot refresh when their first message arrives. Rapid disable/re-enable transitions between
snapshots can still reset the preview. Reloading the editor or losing snapshot access clears the in-browser history.

The master counts debug records received from all pods over the last minute while a viewer lease is active. The CLUSTER
view and canvas badges refresh these counts with the snapshot every five seconds; counters reset on master restart or
node reactivation and do not include records lost before reaching the master. Badge colour and symbol use the master-only
`REDKERN_CDBG_HEAT` thresholds (default `100,1000` messages/minute). Clicking or keyboard-activating a badge filters
CLUSTER to that node. The same setting is `redkernClusterDebugHeat` in settings.js.

CLUSTER also offers **Disable all** for active debug nodes across the instance. It refreshes the active list, asks for
confirmation with the node count, and uses Node-RED's bulk debug API and `debug.write` permission. The operation can be
undone through the editor's history. Nodes enabled after confirmation are not part of that operation.
CLUSTER warns when active nodes or their combined observed rate exceed `REDKERN_CDBG_SOFT_MAX_NODES` (default 10) or
`REDKERN_CDBG_SOFT_MAX_RATE` (default 5000 messages/minute). The warning offers an explicit, undoable action to disable
up to three noisiest nodes for users with `debug.write`; nothing is disabled automatically. The rate covers records
observed by the master during the viewer lease, so losses and messages before a viewer connects are not counted.
The equivalent master settings are `redkernClusterDebugSoftMaxNodes` and `redkernClusterDebugSoftMaxRate`.

Automatic shutoff (CDB-MNY-8) is **not implemented**: debug nodes stay enabled until explicitly disabled. The
`REDKERN_CDBG_AUTO_OFF_MIN` and `REDKERN_CDBG_AUTO_OFF_MSGS` settings described in the specification currently have no
effect. The master logs `CDBG_AUTO_OFF_UNAVAILABLE` on startup and CLUSTER displays a warning. Watch mode and
`REDKERN_CDBG_WATCH_MAX` are also not implemented. These limitations must be addressed before a stable release.

The **Statuses** view shows observed node status changes by pod for a selected node, or nodes with differing observed
statuses on the current flow. Collection starts while a viewer lease is active; it does not reconstruct status changes
that occurred before the viewer connected. Workers publish their latest changes at most once per second, and status
keys expire after 30 seconds. Statuses are redacted and, when `REDKERN_CDBG_ENCRYPT_KEY` is set, encrypted in Redis.
Status records are associated with their viewer lease, so a newly opened lease cannot display records from an earlier one.
Status text can contain application data: `redkern.cdbg.read` grants access to it, and unlabelled personal data is not
masked. Status entries are bounded to 10,000 nodes, 1 MiB per pod and 8 KiB per entry; excess or malformed entries are
rejected with a warning.

The **Warnings and errors** view shows node log entries observed while a viewer lease is active, with a pod filter and
navigation to nodes present in the editor. Each pod retains up to 1,000 entries or 1 MiB, with an 8 KiB entry limit;
oldest entries are evicted with a warning. A non-text log value is omitted rather than traversed. Log entries are
redacted and optionally encrypted in Redis. The snapshot returns at most the newest 5,000 entries across online pods and
indicates when it has been truncated. Text may still contain personal or sensitive data. Anyone with
`redkern.cdbg.read` can read it. Errors handled by Catch nodes are observed from Node-RED's receive hook using only the
Catch error envelope's source ID and message; the plugin does not inspect the original message payload.

Prometheus metrics are planned for beta.1 as set out in [the specification](./docs/spec.md).

Known limitation: on a graceful master shutdown, existing Redis debug streams are not immediately removed; their
five-minute TTL provides eventual cleanup. This does not yet satisfy CDB-ACT-9 and blocks a stable release.
Removing the plugin from the palette stops its runtime resources; Redis keys are left to expire so that asynchronous
removal cannot delete state belonging to a newly installed runtime.
When the plugin is installed or reloaded after flows have started, Node-RED does not expose their current revision to
the plugin. Flow comparison is shown as unavailable until the next flow start or deploy supplies a revision.
Node IDs must contain 1-128 ASCII letters, digits, dots, underscores or hyphens for debug relay and status mirroring.
Unsupported debug IDs are excluded from the relay and logged as `INVALID_DEBUG_NODE_ID`; other nodes continue to work.

## Setup

Install this plugin and `@redkern/node-red-kit` on each Node-RED master/worker participating in the same instance. Set
the following environment variables on every participating pod:

```sh
REDKERN_CDBG_ENABLED=true
REDKERN_CDBG_INSTANCE=production
REDKERN_CDBG_REDIS_URL=rediss://user:password@redis.example:6379/0
REDKERN_CDBG_ROLE=worker
```

Set `REDKERN_CDBG_ROLE=master` on the single Node-RED process that hosts the editor. `REDKERN_CDBG_POD` overrides the
pod label; otherwise `POD_NAME`, then `HOSTNAME`, is used. Redis credentials belong in the URL or in settings.js.
`REDKERN_CDBG_ENCRYPT_KEY` optionally accepts a 32-byte base64 or 64-character hexadecimal AES-256 key; configure the
same key on master and workers.

The equivalent settings.js names are `redkernCdbgEnabled`, `redkernClusterDebugRole`, `redkernClusterDebugInstance`,
`redkernClusterDebugRedisUrl`, `redkernClusterDebugPod`, and `redkernClusterDebugEncryptKey`. Non-empty environment
values take precedence over settings.js. Participation is disabled unless `REDKERN_CDBG_ENABLED=true` or
`redkernCdbgEnabled: true` is explicitly set.

The plugin requires Redis accessible from each pod and `adminAuth` on the master. It creates no worker admin listener.
All plugin data keys have expirations. Worker message streams are batched every 100 ms, capped at 10,000 records / 16
MiB in process memory, retained for five minutes, and trimmed to approximately 10,000 records per debug node.

Debugging sends message content to Redis and the master editor. Credential-like field names and bearer tokens are
redacted; personal data is not masked. Enabling a debug node on a hot path has real transport cost: 100 messages/s at
1 KiB each is about 6 MiB/minute before Redis protocol overhead. Disable debug nodes when they are no longer needed.

## Development

```sh
npm run check
npm run test:integration
npm run bench
```

The integration test requires `redis-server` on PATH and starts an isolated master, three workers, a disabled pod, a
master without admin authentication, and Redis. It checks debug delivery, access control, encryption, revision
differences, queue TTLs, disabling under load, deploy, Redis outage recovery, and master restart. The local release
workflow is configured to run these checks on Node.js 22, 24, and 26 with Node-RED 4.1 and 5; it has not yet been
verified on GitHub Actions.

The benchmark runs an isolated Redis, master and two workers, comparing a disabled plugin with the enabled plugin at
an offered 1,000 messages/s with 1,000-byte payloads. It alternates three trials per worker with debug enabled and
disabled, reports median throughput, verifies the identity, order and content of every relayed record, and fails if
enabled-debug loss exceeds 5%. A baseline below 980 messages/s invalidates the run. The offered-load cap means this
measures delivered throughput at 1,000 messages/s, not maximum capacity or CPU overhead; a difference in capacity above
that rate can be hidden. Results on a shared or loaded machine are not a substitute for the release-candidate load test
on the target deployment.

The manually dispatched `npm-bootstrap.yml` workflow publishes a temporary `0.0.0` placeholder to the `bootstrap`
dist-tag using the `NPM_BOOTSTRAP_TOKEN` secret in the GitHub `npm` environment. npm also assigned this placeholder to
`latest`; do not install the package without checking its version, and do not install `0.0.0`.
The bootstrap cleanup workflow failed with an npm 403 when removing `latest`, including after rotating the token. The
`npm` environment secret exists and npm accepts it for reading package tags, but the registry denies the tag deletion.
Check that the granular token has **Read and write (publish and stage)** access to this package, and that its owner can
manage package dist-tags. If the package requires 2FA for writes, npm's automated token flow may also require the
token's **Bypass 2FA** option, unless package policy prohibits bypass; never disable account 2FA. If token-based writes
are prohibited, remove the tag interactively as a package maintainer instead. Trusted publishing does not verify or fix
this cleanup.
After bootstrap, configure npm trusted publishing for `redkern/node-red-cluster-debug` with workflow filename
`release.yml`, environment `npm`, and permission to run `npm publish`. The release workflow publishes matching version
tags through OIDC; prereleases use the `next` dist-tag. Stable releases are blocked until the remaining production
features and acceptance checks are complete. Verify the trusted publisher before revoking the bootstrap token.
