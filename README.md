# Fire-Watch Event Server

Event ingestion and visualization for OpenShift. 1 000 events/min sustained, 500 evt/s storm peaks, 7-day retention, no data loss.

## Diagram

**[docs/fire-watch.drawio](docs/fire-watch.drawio)** — all pods and components on one canvas.

Open it with:

- the [diagrams.net editor](https://app.diagrams.net/) (File → Open From → Device), or
- the VS Code `hediet.vscode-drawio` extension (click the file), or
- the draw.io desktop app.

The canvas shows the `fire-watch` namespace boundary, all planned pods, the two Routes, the external producer and browser, and every data path with its encoding — the `fw:stream:ingest` Valkey stream, worker fan-out, Valkey replication, Sentinel quorum, and the gateway→browser WebSocket leg.

## Components

| Component | Replicas | Purpose |
|---|---|---|
| http-ingress | 3 | external nginx (HTTP) → `XADD fw:stream:ingest`, 202 only after `WAIT 1` |
| Workers | 3 | `XREADGROUP`, compress, fold into Valkey, `XACK`+`XDEL` last |
| Valkey | 3 | 1 master + 2 replicas, AOF on every pod, `min-replicas-to-write 1`, no operator |
| Valkey Sentinel | 3 | master discovery and failover, quorum 2 |
| sentinel-bridge | 2 | applies `REPLICAOF`, maintains `Endpoints/valkey` (lease-elected) |
| WebSocket gateway | 3..12 | stateless fan-out, HPA on CPU |
| Frontend | 3 | static React + MUI app |
| redis-exporter / valkey-exporter | 1 / 2 | Prometheus exporters for Sentinel and master |

## Documentation

- [Architecture](docs/architecture.md) — components, data flow, failure matrix
- [Fault Tolerance Audit](docs/fault-tolerance.md) — H/A and split-brain verification per component
- [Event Lifecycle](docs/event-lifecycle.md) — severities, close semantics, stream-entry-ID ordering
- [Payload & Compression](docs/payload-and-compression.md) — `msg`/`msgc`, gzip at the worker
- [Valkey](docs/valkey.md) — replication, `min-replicas-to-write`, AOF, the `event:<key>` record model
- [Valkey Sentinel](docs/redis-sentinel.md) — failover, split-brain walkthrough
- [Persistence & Durability](docs/persistence-and-durability.md) — how "no data loss" is met
- [Workers](docs/workers.md) — consumer group, XACK+XDEL-last ordering, retry and XAUTOCLAIM, idempotency
- [WebSocket Server](docs/websocket-server.md) — subscription protocol, HPA
- [Frontend](docs/frontend.md) — static React + MUI app, Routes, CSP, Event Storm tab
- [Networking](docs/networking.md) — Services, Routes, ports, network exposure
- [HTTP Ingress](docs/http-ingress.md) — external nginx → Valkey stream, `XADD` + `WAIT`, per-(device, eventKey) storm shedding
- [Configuration](docs/configuration.md) — Data to columns, Ingest schema, Severity colours, Event retention (also alert/ack/journal TTL), History retention (plus history capacity guard), Journal and Event Storm protection (PostgreSQL `configuration` schema: `columns`, `ingest_schema`, `severity_colors`, `retention`, `storm`)
- [Acknowledgement](docs/acknowledge.md) — operator ack, close and delete
- [Operator Journal](docs/journal.md) — append-only notes per incident
- [History](docs/history.md) — the per-delivery audit trail (`hist:` + `idx:history`)
- [Monitoring](docs/monitoring.md) — the alert set, the two exporters (Sentinel and master), and the metric names that were wrong before
- [Images](docs/images.md) — GHCR build/push workflows, tags, pull secret, pinning, purge, deploy configuration
- [Kustomize](docs/kustomize.md) — base + `ghcr` and `microk8s-lab` overlays
- [Sizing](docs/sizing.md) — capacity model
- [Validation](docs/validation.md) — failure drills and acceptance gate
- [Roadmap](docs/roadmap.md) — phases, manifest inventory, open decisions

## Deploy

`k8s/` is a Kustomize tree. The base is the production shape (OpenShift); `k8s/overlays/ghcr` uses the same shape with images pulled from GHCR.

### 1. Configuration first

Secrets are **not** in the base manifests, so nothing secret can enter git. There are two ways to create the same two Secrets — pick one:

**A. Locally (works today, any cluster you can reach)**

```bash
cp .env.example .env                    # or use the generated .env already present
./scripts/create-secrets.sh --dry-run   # inspect the rendered Secrets
./scripts/create-secrets.sh             # create/update them in $NAMESPACE
```

**B. From GitHub (`.github/workflows/deploy.yaml`, manual trigger)**

The workflow runs against the **`prod`** GitHub Environment and uses its variables and secrets. Set them at **Settings → Environments → prod**:

| Store | Names |
|---|---|
| Variables (plaintext) | `NAMESPACE` |
| Secrets (masked) | `VALKEY_PASSWORD`, `FW_INGEST_TOKEN`, `KUBECONFIG_B64` |

`NAMESPACE` must match the namespace hard-coded in `k8s/base` and `k8s/overlays/ghcr`: `fire-watch`. The workflow refuses to run when they disagree.

Then run the **Deploy** workflow, picking the overlay. It defaults to `dry_run: true`, so a first run validates without changing anything.

> A GitHub-hosted runner cannot reach a private LAN (e.g. MicroK8s on `192.168.50.x`). Path B needs a self-hosted runner or a publicly reachable API server — see [docs/images.md](docs/images.md) §9.4.

Either path produces identical Kubernetes objects; pods read the Secret via `secretKeyRef` and never see `.env` or GitHub. `.env` is git-ignored, `.env.example` is the committed template.

The script reads one file, so the Valkey password the pods get and the password the Sentinels seed into `sentinel.conf` are provably the same string — the old commented-out snippet in `k8s/base/kustomization.yaml` regenerated a fresh password per invocation, which would have brought the cluster up with mismatched credentials.

| Secret | Keys | Consumed by |
|---|---|---|
| `fire-watch-valkey` | `password` | Valkey `requirepass`/`masterauth`, all 3 Sentinels, http-ingress, workers, ws-gateway, sentinel-bridge, both exporters |
| `fire-watch-ingress` | `token` | http-ingress bearer auth |

Rotation notes — including the extra Sentinel step that a Valkey password change needs — are in `.env`.

### 2. Build images (on demand)

Each service has its own workflow. A push to `main` touching the service builds and pushes `ghcr.io/cucumberone/fire-watch/<service>`; manual dispatch is also available. The job is bound to the `prod` environment but does not read any of its variables.

The image path is hard-coded (`ghcr.io/cucumberone/fire-watch/<service>`) and must match the `newName:` entries in `k8s/overlays/ghcr`. See [docs/images.md](docs/images.md) §1.2.

### 3. Workloads

```bash
kubectl kustomize k8s/base | less                     # review production shape
kubectl apply -k k8s/base                             # OpenShift internal registry images
kubectl apply -k k8s/overlays/ghcr                    # production shape, GHCR images
kubectl apply -k k8s/overlays/microk8s-lab            # 3-replica shape on MicroK8s (fire-watch-lab)
```

See [docs/kustomize.md](docs/kustomize.md) for the tree and overlay rules.


## Status

**Manifests implemented.** `k8s/base` renders 45 objects. `k8s/overlays/ghcr` renders the same 45 with every service image repointed at GHCR; `k8s/overlays/microk8s-lab` renders 42 (Routes and HPA deleted for MicroK8s). All verified with `kubectl kustomize`.

Still needed before a real deploy:

| Item | Why |
|---|---|
| ~~Build images: `worker`, `ws-gateway`, `frontend`, `http-ingress`, `sentinel-bridge`~~ | done — run the per-service workflow on demand; it pushes to GHCR ([docs/images.md](docs/images.md)) |
| Pin real image digests | base uses tags; production requires digests |
| ~~Create the Secrets~~ | done — `./scripts/create-secrets.sh` reads `.env`, or use the Deploy workflow |
| Set Variables + Secrets for the `prod` Environment | only if deploying from CI — see §1 option B |
| Confirm node size | 52Gi Valkey limit needs 128 GiB nodes to reschedule ([docs/sizing.md](docs/sizing.md) §3.3) |
| `ghcr-pull` pull secret | only if deploying via `k8s/overlays/ghcr` and the packages stay private ([docs/images.md](docs/images.md) §5) |

`sentinel-bridge` is implemented — [services/sentinel-bridge](services/sentinel-bridge/). It needed a container build, not a rewrite, and CI now builds it.

## License

MIT — see [LICENSE](LICENSE).
