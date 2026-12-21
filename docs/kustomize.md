# Kubernetes Layout: Kustomize + Overlays

`k8s/` is a **Kustomize** tree, not a flat directory of YAML. One base describes the production-shaped deployment, overlays adjust it for a specific deployment.

**Status: implemented and rendering.** `kustomize build k8s/base` produces 42 objects and `k8s/overlays/ghcr` produces the same 42 with GHCR image references. The message-broker manifests were removed; the ingest queue is the Valkey stream `fw:stream:ingest` ([architecture.md](architecture.md) §4). The values below are verified against the rendered output, not aspirational.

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
    └── ghcr/                      # production shape, images from GHCR
        └── kustomization.yaml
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

The base is **the plan in this repo, unchanged**: 3 replicas per component, required anti-affinity, PDBs, 52Gi Valkey limits, 128 GiB nodes assumed. It is the artifact the fault-tolerance audit ([fault-tolerance.md](fault-tolerance.md)) is written against.

```yaml
# k8s/base/kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: fire-watch
resources:
  - 00-namespace.yaml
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

- required pod anti-affinity on all 7 workloads
- a PDB for every workload
- pinned image digests
- explicit `resources` on every container
- probes on every container
- `runAsNonRoot`, `allowPrivilegeEscalation: false`

## 3. Rules for overlay authors

1. **Overlays never change the design.** They change replicas, resources, storage sizes, schedules and hostnames. Anything that alters a durability or safety invariant belongs in the base and must be reviewed there.
2. **A dropped argument is a dropped invariant.** Because Kustomize replaces lists, every `args` patch must be written out in full and diffed against the base.
3. **Every overlay must render.** `kubectl kustomize <overlay>` is part of review; a broken overlay is not a documentation gap, it is a broken deliverable.
4. **Deleting resources is explicit.** PDBs are removed with `$patch: delete`, never by omitting the file from `resources` — omitting it would also silently drop it from every future overlay.
5. **`imagePullPolicy` lives in the base, not in an overlay.** All five GHCR Deployments set `Always`, because the overlays use the mutable tag `latest` and `IfNotPresent` would silently keep running a stale cached image after a rebuild ([images.md](images.md) §7.1). Overlays change `newTag`; they must not weaken the pull policy while the tag stays mutable. Once an environment pins an immutable tag, `IfNotPresent` becomes correct — that change belongs in the base with the rest of the invariant, deliberately.
