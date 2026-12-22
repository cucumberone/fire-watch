#!/usr/bin/env bash
# Rolling restart drill (docs/validation.md §7) for the stateful core and the
# stateless tier: valkey, sentinel, workers, ws-gateway, http-ingress, frontend.
#
# Order: valkey first, so the failover path is exercised while the sentinels and
# consumers (workers, ws-gateway, http-ingress) are still healthy and can absorb
# it. Sentinel follows valkey; OrderedReady keeps a 2/3 quorum at every step.
set -euo pipefail

NS=${NAMESPACE:-fire-watch}
KUBECTL=${KUBECTL:-kubectl}
TIMEOUT=${ROLLOUT_TIMEOUT:-600s}

roll() {
  local kind=$1 name=$2
  local t0 t1
  t0=$(date +%s)
  echo "==> rollout restart ${kind}/${name} (ns ${NS})"
  "$KUBECTL" -n "$NS" rollout restart "${kind}/${name}"
  "$KUBECTL" -n "$NS" rollout status "${kind}/${name}" --timeout="$TIMEOUT"
  t1=$(date +%s)
  echo "    ${kind}/${name} rolled in $((t1 - t0))s"
}

roll statefulset valkey
roll statefulset sentinel
roll deployment worker
roll deployment ws-gateway
roll deployment http-ingress
roll deployment frontend

echo "==> all rollouts complete"
"$KUBECTL" -n "$NS" get pods -o wide
