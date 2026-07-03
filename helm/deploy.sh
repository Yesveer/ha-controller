#!/usr/bin/env bash
# Deploy ha-controller to all clusters in the ring.
#
# Usage:
#   ./helm/deploy.sh [--dry-run]
#   KUBECONFIG=/path/to/kubeconfig ./helm/deploy.sh
#
# Prerequisites:
#   - helm 3.x installed
#   - Merged kubeconfig secret pre-created on every cluster:
#       kubectl create secret generic ha-controller-kubeconfig \
#         --from-file=config=/path/to/merged.kubeconfig \
#         -n keycloak --context <cluster-ctx>

set -euo pipefail

CHART_DIR="$(cd "$(dirname "$0")" && pwd)"
RELEASE="ha-controller"
NAMESPACE="keycloak"
KUBECONFIG="${KUBECONFIG:-/Users/yesveer/Downloads/Yesveer-Devops/Cilium Mesh Cluster/kubeconfig.yaml}"

# ── Cluster configuration ─────────────────────────────────────────────────────
# Format: "clusterKey:kubeconfigContext:nodeIP:nodeName"
CLUSTER_1="cluster1:kubernetes-admin@kubernetes-1:172.16.108.39:ckp-1"
CLUSTER_2="cluster2:kubernetes-admin@kubernetes-2:172.16.108.21:ckp-2"
# 2-cluster setup — no spare
CLUSTER_3=""

# Initial ring state — cluster1 is primary; cluster2 is standby
RING_PRIMARY="cluster1"
RING_STANDBY="cluster2"
RING_SPARE=""

# Container image on Docker Hub — build+push with: make push
IMAGE_REPO="kaa1bhairav/ha-controller"
IMAGE_TAG="latest"
IMAGE_PULL_POLICY="Always"

# ── Helpers ───────────────────────────────────────────────────────────────────
DRY_RUN=""
[[ "${1:-}" == "--dry-run" ]] && DRY_RUN="--dry-run"

parse_cluster() {
  local entry="$1"
  IFS=':' read -r key ctx ip name <<< "$entry"
  echo "$key $ctx $ip $name"
}

deploy_cluster() {
  local self_key="$1"
  local self_ctx="$2"

  read -r k1 c1 ip1 n1 <<< "$(parse_cluster "$CLUSTER_1")"
  read -r k2 c2 ip2 n2 <<< "$(parse_cluster "$CLUSTER_2")"

  local c3="" ip3="" n3="" k3=""
  local extra_set=""
  if [[ -n "$CLUSTER_3" ]]; then
    read -r k3 c3 ip3 n3 <<< "$(parse_cluster "$CLUSTER_3")"
    extra_set="--set ringState.cluster3.context=${c3} \
               --set ringState.cluster3.nodeIP=${ip3} \
               --set ringState.cluster3.nodeName=${n3}"
  fi

  echo ""
  echo "=== Deploying to ${self_key} (context: ${self_ctx}) ==="

  # shellcheck disable=SC2086
  helm upgrade --install "$RELEASE" "$CHART_DIR" \
    --kube-context "$self_ctx" \
    --kubeconfig "$KUBECONFIG" \
    --namespace "$NAMESPACE" \
    --create-namespace \
    --set config.myClusterName="$self_key" \
    --set config.namespace="$NAMESPACE" \
    --set image.repository="$IMAGE_REPO" \
    --set image.tag="$IMAGE_TAG" \
    --set image.pullPolicy="$IMAGE_PULL_POLICY" \
    --set ringState.primary="$RING_PRIMARY" \
    --set ringState.standby="$RING_STANDBY" \
    --set "ringState.spare=${RING_SPARE}" \
    --set "ringState.cluster1.context=${c1}" \
    --set "ringState.cluster1.nodeIP=${ip1}" \
    --set "ringState.cluster1.nodeName=${n1}" \
    --set "ringState.cluster2.context=${c2}" \
    --set "ringState.cluster2.nodeIP=${ip2}" \
    --set "ringState.cluster2.nodeName=${n2}" \
    ${extra_set} \
    --timeout 8m \
    --wait \
    ${DRY_RUN}

  echo "  Done: ${self_key}"
}

# ── Deploy to both clusters ───────────────────────────────────────────────────
read -r k1 c1 _ _ <<< "$(parse_cluster "$CLUSTER_1")"
deploy_cluster "$k1" "$c1"

read -r k2 c2 _ _ <<< "$(parse_cluster "$CLUSTER_2")"
deploy_cluster "$k2" "$c2"

echo ""
echo "=== Deployment complete ==="
echo "Pods:  kubectl get pods -n $NAMESPACE -l app=ha-controller --context kubernetes-admin@kubernetes-1"
echo "       kubectl get pods -n $NAMESPACE -l app=ha-controller --context kubernetes-admin@kubernetes-2"
echo "Logs1: kubectl logs -n $NAMESPACE -l app=ha-controller --context kubernetes-admin@kubernetes-1 -f"
echo "Logs2: kubectl logs -n $NAMESPACE -l app=ha-controller --context kubernetes-admin@kubernetes-2 -f"
