# Kubernetes Layout: Kustomize + Overlays

`k8s/` is a **Kustomize** tree, not a flat directory of YAML. One base describes the production-shaped deployment, overlays adjust it for a specific deployment.

**Status: implemented and rendering.** `kustomize build k8s/base` produces 45 objects; `k8s/overlays/ghcr` produces the same 45 with GHCR image references; `k8s/overlays/microk8s-lab` produces 42 (the OpenShift `Route`s and the `ws-gateway` HPA are deleted, see §5). The message-broker manifests were removed; the ingest queue is the Valkey stream `fw:stream:ingest` ([architecture.md](architecture.md) §4). The values below are verified against the rendered output, not aspirational.

```
k8s/
├── base/                          # the plan of record (3 replicas, H/A, full sizing)
│   ├── kustomization.yaml
│   ├── 01-pdb.yaml
│   ├── 20-valkey-config.yaml
│   ├── 20-event-fold-config.yaml
│   ├── 22-valkey-services.yaml
│   ├── 23-valkey-statefulset.yaml
│   ├── 30-sentinel-config.yaml
│   ├── 31-sentinel-statefulset.yaml
│   ├── 32-sentinel-bridge.yaml
│   ├── 33-redis-exporter.yaml
│   ├── 34-http-ingress.yaml
│   ├── 40-workers.yaml
│   ├── 41-ws-gateway.yaml
│   ├── 42-frontend.yaml
│   └── 60-monitoring.yaml
└── overlays/
    ├── ghcr/                      # production shape, images from GHCR
    │   └── kustomization.yaml
    └── microk8s-lab/              # 3-replica shape on MicroK8s, fire-watch-lab namespace
        ├── kustomization.yaml
        └── patches/
```

## 1. Why Kustomize and not Helm

| | Kustomize | Helm |
|---|---|---|
| Templating | none — plain YAML patched | Go templates + values |
| Readability of the artifact | the committed files *are* the manifests | the rendered output must be generated to be read |
| Where environment differences live | one small overlay per environment | values files, often sprawling |
| Native to `kubectl`/OpenShift | yes (`kubectl apply -k`) | needs Helm on the operator's machine |

The deployment has a fixed component list and one production environment. Kustomize's overlay model fits that precisely; Helm's templating would add a variable layer with no payoff.

## 2. Base

The base is **the plan in this repo, unchanged**: 3 replicas per component, required anti-affinity (the HPA-scaled `ws-gateway` uses `topologySpreadConstraints`), PDBs, and a `maxSurge: 0 / maxUnavailable: 1` RollingUpdate on every Deployment. Valkey is sized at the small-start 512Mi pod limit / 256mb `maxmemory` so it schedules on modest nodes; the production target (52Gi pod limit / `maxmemory 40gb`, 128 GiB nodes) is documented in [sizing.md](sizing.md) §3.4 and must be raised in the base together. It is the artifact the fault-tolerance audit ([fault-tolerance.md](fault-tolerance.md)) is written against.

```yaml
# k8s/base/kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: fire-watch
resources:
  - 01-pdb.yaml
  - 20-valkey-config.yaml
  - 20-event-fold-config.yaml
  - 22-valkey-services.yaml
  - 23-valkey-statefulset.yaml
  - 30-sentinel-config.yaml
  - 31-sentinel-statefulset.yaml
  - 32-sentinel-bridge.yaml
  - 33-redis-exporter.yaml
  - 34-http-ingress.yaml
  - 40-workers.yaml
  - 41-ws-gateway.yaml
  - 42-frontend.yaml
  - 60-monitoring.yaml
```

Rules the base follows that overlays must **not** silently break:

- required pod anti-affinity on every multi-replica workload (all core components plus `valkey-exporter`; `redis-exporter` is single-replica), except the HPA-scaled `ws-gateway`, which uses `topologySpreadConstraints` (`maxSkew: 1`, `DoNotSchedule`) so it can scale past one pod per node
- `strategy: RollingUpdate` with `maxSurge: 0 / maxUnavailable: 1` on every Deployment — the default surge pod has nowhere to schedule under required anti-affinity and deadlocks the rollout
- a PDB for each of the 7 core workloads (exporters deliberately have none)
- explicit `resources` on every container
- probes on every container
- `runAsNonRoot`, `allowPrivilegeEscalation: false`
- image references are pinned digests in production; the base currently uses tags (`:latest` for the five service images in the internal registry, `valkey/valkey:8.1`, `redis_exporter:v1.66.0`)

## 3. Rules for overlay authors

1. **Overlays never change the design.** They change replicas, resources, storage sizes, schedules and hostnames. Anything that alters a durability or safety invariant belongs in the base and must be reviewed there.
2. **A dropped argument is a dropped invariant.** Because Kustomize replaces lists, every `args` patch must be written out in full and diffed against the base.
3. **Every overlay must render.** `kubectl kustomize <overlay>` is part of review; a broken overlay is not a documentation gap, it is a broken deliverable.
4. **Deleting resources is explicit.** PDBs are removed with `$patch: delete`, never by omitting the file from `resources` — omitting it would also silently drop it from every future overlay.
5. **`imagePullPolicy` lives in the base, not in an overlay.** The five service Deployments (`sentinel-bridge`, `http-ingress`, `worker`, `ws-gateway`, `frontend`) set `Always` in the base, because the tags are mutable and `IfNotPresent` would silently keep running a stale cached image after a rebuild ([images.md](images.md) §7.1). `valkey`, `sentinel` and the exporters use `IfNotPresent` with immutable-ish upstream tags. Overlays change `newTag`; they must not weaken the pull policy while the tag stays mutable. Once an environment pins an immutable tag or digest, `IfNotPresent` becomes correct — that change belongs in the base with the rest of the invariant, deliberately.

## 5. The `microk8s-lab` overlay

`k8s/overlays/microk8s-lab` is the production 3-replica shape applied to the local
MicroK8s cluster in the `fire-watch-lab` namespace. It exists because the cluster is
not OpenShift and has no metrics-server, and because a few values are environment
facts rather than design choices:

| Patch | Why |
|---|---|
| `delete-routes.yaml` | `route.openshift.io/v1` does not exist on MicroK8s; the two Routes would fail to apply |
| `nodeport-services.yaml` | frontend and ws-gateway are NodePorts (30800 / 30300) instead of Routes, preserving the existing entry points |
| `delete-hpa.yaml` | no metrics-server, so the HPA cannot compute CPU utilization; the Deployment stays at the base's 3 replicas |
| `valkey-storage.yaml`, `sentinel-storage.yaml` | `volumeClaimTemplates` are immutable, so they match the volumes the running StatefulSets already claim (2Gi / 256Mi). Three 64Gi Valkey volumes would not fit Longhorn (3 replicas each) on these nodes |
| `sentinel-config.yaml` | the monitor line names `valkey-0.valkey-headless.fire-watch-lab.svc.cluster.local` instead of the base's `fire-watch` namespace |
| `frontend-config.yaml` | `config.json` points `wsUrl` at `ws://127.0.0.1:30300` with `resolveWsHostFromPage: true` |

Images are patched to GHCR like `overlays/ghcr`; the GHCR packages are public, so the
overlay adds no `imagePullSecrets` and `fire-watch-lab` needs no `ghcr-pull` secret.

```bash
kubectl apply -k k8s/overlays/microk8s-lab
```

Secrets are still created out of band (`./scripts/create-secrets.sh` with
`NAMESPACE=fire-watch-lab`). The base declares no `Namespace`, `ResourceQuota` or
`LimitRange`, so applying into an existing namespace changes nothing else in it.
