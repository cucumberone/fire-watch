# Valkey Sentinel

Purpose: provide master discovery and failover for Valkey without the Valkey operator.

## 1. Why Sentinel at all

Valkey provides a primary-replica data plane but no control plane: it will not detect that the master died, will not promote a replica, and will not tell clients where the new master is. The Valkey operator normally fills that gap; it is off the table. Sentinel is the standard, battle-tested substitute and speaks plain RESP, so it works against Valkey unchanged. The manifests run Valkey's own Sentinel (`valkey-sentinel` from the `valkey/valkey` image), not the legacy `redis-sentinel` binary; the protocol and the file name `redis-sentinel.md` are kept for continuity.

| Feature needed | Valkey server | Sentinel |
|---|---|---|
| Replicate data | yes | n/a |
| Detect master failure | no | yes |
| Promote replica | no (only on command) | yes |
| Tell clients the master address | no | yes |
| Handle split brain | no | yes, via quorum |

## 2. Topology

| Item | Value |
|---|---|
| Image | `docker.io/valkey/valkey:8.1` (runs `valkey-sentinel`; pin a digest for production) |
| Kind | `StatefulSet`, 3 replicas, `podManagementPolicy: OrderedReady` |
| Command | `valkey-sentinel /data/sentinel.conf` |
| Service | `sentinel-headless` — `clusterIP: None` |
| Port | 26379 |
| Storage | **1Gi PVC per pod** — `sentinel.conf` must persist ([§3.2](../docs/fault-tolerance.md)) |
| Anti-affinity | **required** against `app.kubernetes.io/name=sentinel`, `topologyKey: kubernetes.io/hostname` |
| PDB | `minAvailable: 2` |

**The config must be persistent — this was originally specified as `emptyDir` and that was a defect.** Sentinel stores a monotonically increasing **config epoch** in `sentinel.conf` and uses it to reject stale failover votes. With an ephemeral file, a restarted sentinel advertises epoch 0 and can vote for a *second* failover while the first is still propagating — two masters, which is precisely the split brain the quorum exists to prevent. Losing the topology is recoverable; losing the epoch is not. See [fault-tolerance.md](fault-tolerance.md) §3.2.

## 3. Configuration

```conf
# sentinel.conf (ConfigMap: sentinel-config, copied to /data on first boot only)
port 26379
dir /data
sentinel resolve-hostnames yes
sentinel announce-hostnames yes
sentinel monitor fire-watch-valkey valkey-0.valkey-headless.fire-watch.svc.cluster.local 6379 2
sentinel auth-pass fire-watch-valkey __VALKEY_PASSWORD__   # ConfigMap template, substituted by the init container
sentinel down-after-milliseconds fire-watch-valkey 5000
sentinel failover-timeout fire-watch-valkey 60000
sentinel parallel-syncs fire-watch-valkey 1
sentinel deny-scripts-reconfig yes
```

The init container copies the ConfigMap to `/data/sentinel.conf` **only if the file does not already exist**, so Sentinel's own `+config-rewrite` survives pod restarts. Sentinel rewrites this file on every failover — an init container that overwrote it unconditionally would reset the config epoch on every restart.

Key parameters:

| Parameter | Value | Rationale |
|---|---|---|
| `quorum` | `2` | Of 3 sentinels, 2 must agree a master is down. Prevents one flaky sentinel from triggering failover. |
| `down-after-milliseconds` | `5000` | Fast enough to keep write stalls short; not so fast that a GC pause causes a spurious failover. |
| `failover-timeout` | `60000` | Caps how long a stuck failover can block a retry. |
| `parallel-syncs` | `1` | Reconciling one replica at a time keeps read capacity while the other replica is still stale. |
| `resolve-hostnames` / `announce-hostnames` | `yes` | Essential: Sentinel otherwise reports bare IPs, which are unstable in K8s. |

Sentinel rewrites its config on failover, so the file must live on a writable, **persistent** volume. The ConfigMap is copied in by an init container only when absent (§2).

## 4. The role-application problem (and its solution)

Sentinel can promote a replica, but the promoted pod is still `valkey-2`, i.e. behind a stable DNS name that other manifests hard-coded as a replica. Two gaps remain:

1. Client-facing Service must point at the current master.
2. A restarted pod must rejoin as a replica of the current master, not of `valkey-0`.

Both are closed by one small controller, `sentinel-bridge` — a Deployment with **2 replicas** and `coordination.k8s.io/v1` `Lease` leader election, spread by required anti-affinity. Only the lease holder acts; the standby takes over within one lease duration (15s). A single-replica bridge would be a single point of failure for master discovery ([fault-tolerance.md](fault-tolerance.md) §3.5).

Its probes are `GET /livez` (startup 5 s × 12, liveness 30 s × 6) and `GET /readyz`
(readiness 10 s × 3) on port 8081. Startup uses the process-only path so a slow API
server or Sentinel at boot holds the pod NotReady instead of restarting it.

**Implemented:** [services/sentinel-bridge](../services/sentinel-bridge/) — source, tests, container config and the full env reference.

```text
loop every 5s:
  master := SENTINEL get-master-addr-by-name fire-watch-valkey
  role   := sentinel report of each pod (SENTINEL replicas fire-watch-valkey)
  master := re-read SENTINEL get-master-addr-by-name (a promotion may land during the ROLE scan)
  rewrite Endpoints/valkey -> the master pod only (or to zero addresses if the guard trips)
  for each replica: if its reported master != master -> REPLICAOF master 6379
  demote a stray master ONLY when Sentinel's designated master is confirmed ready
    and reporting role:master; otherwise leave every role untouched this cycle
  optional (FW_ENABLE_FAILOVER_REQUEST=false by default): if master is unreachable and Sentinel is not handling it, request a failover
```

**The re-read and the confirmation gate are not defensive extras.** On 2026-12-22 a
Valkey rolling restart produced a 2m15s write outage because both were missing:
Sentinel was read BEFORE the multi-second ROLE scan and still named the pod being
restarted; the promotion of `valkey-2` landed during that scan, so the bridge saw
`valkey-2` reporting `master`, compared it against its stale `valkey-0` answer, and
sent `REPLICAOF valkey-0` — **undoing the promotion**. With the endpoint then withheld
(no master with a replica), ingest was 503 until the next promotion two minutes later.
Now: a fresh Sentinel answer is taken after the ROLE scan, and a pod is demoted or
repointed only when the designated master is itself ready and reporting `master`.

Why a controller and not `--replicaof` in the manifest: a hard-coded `--replicaof valkey-0` makes every pod boot believing it is subordinate to `-0`. After a failover that is wrong, and the pod would wipe its data and full-sync from a demoted node.

Alternative considered and rejected: giving each pod a startup script that asks Sentinel for the master. It works, but only at boot — it cannot fix `Endpoints/valkey`, and it re-introduces an ordering dependency on Sentinel readiness.

### 4.1 Two lease defects that made leadership impossible

`sentinel-bridge` was `1/1 Running` and serving `/readyz: ready` while holding **no
lease at all**. Both causes are in `@kubernetes/client-node` interop, and both were
masked by error handling that treated real faults as benign races.

**Lease times are `MicroTime`, not millisecond RFC3339.** `spec.acquireTime` and
`spec.renewTime` must carry **exactly six** fractional digits. `Date#toISOString()`
emits three, and the API server rejects the body:

```
400 BadRequest: Lease in version "v1" cannot be handled as a Lease:
    parsing time "...58.666Z" as "2006-01-02T15:04:05.000000Z07:00":
    cannot parse ".666Z" as ".000000"
```

Format with `d.toISOString().replace(/\.(\d{3})Z$/, '.$1000Z')`. JS has only
millisecond resolution, so pad rather than imply finer precision.

**`readNamespacedLease` resolves to an envelope, not the object.** In
`@kubernetes/client-node` 0.22.x the call is positional
(`readNamespacedLease(name, namespace, ...)`) *and* returns
`{ response, body }`. Code that consumed the promise directly got an object with no
`spec`, which reads as "another replica holds an expired lease", so every cycle took
the takeover path and replaced the Lease with a metadata-less body:

```
400 BadRequest: the name of the object (… based on URL) was undeterminable: name must be provided
```

Return `res?.body ?? res` so a future client upgrade cannot silently break it.

**Why it was invisible.** Every lease failure was logged at `debug` as
`lease create race lost`, and `/readyz` reports readiness for a standby by design —
so the process looked healthy and reported `ready`. Two rules follow:

- Only an HTTP **409** is a lost race. Everything else is a fault and must be logged
  at `error` and rethrown.
- Readiness deliberately does **not** prove leadership (a standby is ready), so
  leadership must be verified from the cluster: `kubectl get lease
  sentinel-bridge-leader` must exist and name the current pod.

### 4.2 The same call-convention defect in the pod/Endpoints layer

Fixing the lease exposed the identical mistake in `kube.js`, where it was worse
because it produced a *plausible wrong answer* instead of an error. `0.22.x` takes
**positional** arguments and resolves to an envelope `{ response, body }`; the code
used the v1.x object form and read `.items` off the envelope, which is `undefined`.

Result, on a healthy one-pod cluster, with the leader lease correctly held:

```json
{"level":"warn","msg":"no valkey pods found","selector":"app.kubernetes.io/name=valkey"}
```

Nothing threw. An empty pod list is indistinguishable from an empty namespace, so
the bridge silently stopped reconciling — the worst failure mode for a controller
that mutates cluster state. All four `CoreV1Api` calls are affected:

| Call | 0.22.x positional signature |
|---|---|
| `listNamespacedPod` | `(namespace, pretty, allowWatchBookmarks, _continue, fieldSelector, labelSelector, …)` — `labelSelector` is the **6th** argument |
| `replaceNamespacedEndpoints` | `(name, namespace, body, …)` |
| `createNamespacedEndpoints` | `(namespace, body, …)` |
| `patchNamespacedPod` | `(name, namespace, body, …)` |

`kube.test.js` now asserts the argument *positions*, not just the results, so the
object form cannot come back unnoticed. The general lesson: when a generated client
is pinned to an older major version, write a test that pins the calling convention.
Type checking would have caught none of this — the object form is structurally valid
in every version that accepts it.

## 5. Client behaviour

http-ingress, workers and the gateway resolve the master through Sentinel at startup and on reconnect:

| Language | Library | Mechanism |
|---|---|---|
| Node.js (all services) | `ioredis` | open a short-lived connection to each Sentinel in turn and send `SENTINEL get-master-addr-by-name fire-watch-valkey`, then connect to the returned master with a plain client; re-resolve on `READONLY` / connection loss |
| Go (if used) | `go-redis` | `redis.NewFailoverClient` |
| Python (if used) | `redis-py` | `redis.sentinel.Sentinel(...).master_for(...)` |

Hard rules:

- **Never** use `valkey-0.valkey-headless...` or any pod IP as a connection target in application code.
- Use Sentinel resolution, or the `valkey` Service (whose Endpoints the bridge keeps correct). Sentinel resolution is preferred: it survives the up-to-5s window where `Endpoints/valkey` still points at the old master.
- Enable `retry_strategy` / reconnect with exponential backoff; a failover causes at most a few seconds of `READONLY` or connection errors.

## 6. Split-brain walkthrough

Settings that decide the outcome: 3 sentinels, `quorum 2` (2 must agree to fail
over), `min-replicas-to-write 1` + `min-replicas-max-lag 10` on every Valkey pod,
`FW_WRITE_GUARD_MIN_REPLICAS 1` on the bridge, `WAIT 1` at every producer.

### 6.1 Master isolated from both replicas

Scenario: `node1` is partitioned from `node2` and `node3`. `valkey-0` (master) runs on `node1`.

```mermaid
sequenceDiagram
  participant Old as valkey-0 (node1, partitioned)
  participant S2 as sentinel on node2
  participant S3 as sentinel on node3
  participant New as valkey-1 (node2)

  Note over Old: sees 0 replicas within 10 s<br/>-> NOREPLICAS on every write
  S2->>Old: PING (timeout)
  S3->>Old: PING (timeout)
  S2->>S3: is master down? (quorum 2/3 reached)
  S3->>S2: yes
  S2->>New: SLAVEOF NO ONE
  Note over New: promoted, sees valkey-2 -> accepts writes
  S2->>S2: publish new master = valkey-1
  Note over Old: write-guard trips<br/>(connected_slaves = 0)
  Note over Old: old master removed from Service
  Note over Old: on rejoin -> REPLICAOF valkey-1,<br/>tail discarded (empty: it refused writes)
```

Outcomes:

| Guarantee | Status |
|---|---|
| Two masters accepting writes | Prevented — the engine refuses on the isolated side (`min-replicas-to-write 1`), quorum 2/3 promotes on the other |
| Writes on the minority side reachable from clients | Prevented (clients use Sentinel/Service; the engine refuses anyway) |
| Writes on the minority side that bypass routing | Refused by the engine (`NOREPLICAS`) |
| Ingest during the switch | http-ingress answers 503 until it re-resolves; nginx retries; workers leave entries pending |
| Data loss | None for acknowledged events: every 202 waited for a replica (`WAIT 1`), and that replica is on the majority side |

### 6.2 Master keeps one replica on its side

Scenario: `node1` and `node2` (with `valkey-0` master and `valkey-1` replica) are cut
off from `node3`, but **two sentinels** end up on the `node3` side (e.g. a sentinel
pod was rescheduled there, or the partition is asymmetric).

1. The `node3`-side sentinels reach quorum and promote `valkey-2`.
2. `valkey-0` still sees `valkey-1` with a fresh ack, so `min-replicas-to-write 1`
   is satisfied and it **keeps accepting writes** from any client still connected to it.
   `WAIT 1` also succeeds there, because `valkey-1` acknowledges.
3. The bridge (following Sentinel) points `Endpoints/valkey` at `valkey-2`; clients
   that reconnect or re-resolve through Sentinel move to `valkey-2`.
4. On heal, `valkey-0` and `valkey-1` are made replicas of `valkey-2`; writes they
   accepted in steps 2–3 are **discarded**.

This is the window `min-replicas-to-write 1` accepts in exchange for surviving the
loss of any one Valkey pod. It is bounded by client re-resolution, the bridge's
endpoint withholding, nginx retrying 503s, and worker redelivery of entries that
were not `XACK`ed on the new master. With the earlier setting of 2, step 2 would have
refused — but losing either replica would also have stopped ingest. Full reasoning:
[fault-tolerance.md](fault-tolerance.md) §4.1.

Normal placement (one sentinel per node, required anti-affinity) makes 6.2 need two
faults at once; 6.1 is the single-partition case.
## 7. Monitoring

Sentinel speaks RESP on 26379 and has **no HTTP endpoint**, so Prometheus cannot scrape it directly. A `redis-exporter` Deployment bridges that ([k8s/base/33-redis-exporter.yaml](../k8s/base/33-redis-exporter.yaml)). Rules are in [k8s/base/60-monitoring.yaml](../k8s/base/60-monitoring.yaml).

| Signal | Alert |
|---|---|
| `redis_sentinel_master_status{master_name="fire-watch-valkey"}` | `!= 1` for 2 min |
| sentinel count reporting the master | `< 2` for 5 min — quorum is lost, no failover possible |
| `redis_sentinel_master_role_changes_total` | `> 2` per hour — failover flapping |
| `redis_sentinel_master_status` series count | `!= 3` for 5 min |
| pod label `fire-watch.io/writable=false` | `> 0` for 5 min (same signal as Valkey §7) |

`redis_sentinel_*` metric names come from the exporter, not from Sentinel itself, and they vary by exporter version. Verify against the running exporter before trusting the rules:

```bash
kubectl -n fire-watch exec deploy/redis-exporter -- wget -qO- localhost:9121/metrics | grep sentinel
```

## 8. Verification checklist

```bash
kubectl -n fire-watch exec sentinel-0 -- valkey-cli -p 26379 SENTINEL masters
# expect: name fire-watch-valkey, flags master, num-slaves 2, num-other-sentinels 2, quorum 2
kubectl -n fire-watch exec sentinel-0 -- valkey-cli -p 26379 SENTINEL replicas fire-watch-valkey
# expect: 2 replicas with master-link-status ok
kubectl -n fire-watch exec sentinel-0 -- valkey-cli -p 26379 SENTINEL get-master-addr-by-name fire-watch-valkey
kubectl -n fire-watch get endpoints valkey   # must list exactly the master pod IP

# forced failover rehearsal
kubectl -n fire-watch exec sentinel-0 -- valkey-cli -p 26379 SENTINEL failover fire-watch-valkey
kubectl -n fire-watch exec sentinel-0 -- valkey-cli -p 26379 SENTINEL get-master-addr-by-name fire-watch-valkey
# expect: a different pod IP within ~10s; Endpoints/valkey follows within 5s
```
