#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
  printf 'Usage: %s <kubectl-context> <image-reference>\n' "$0" >&2
  exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"
context=$1
image=$2
namespace=go-stream-analytics
kubectl --context "$context" get nodes
kubectl --context "$context" apply -f kubernetes/application/namespace.yaml
kubectl_for_project=(kubectl --context "$context" --namespace "$namespace")
helm_for_project=(helm --kube-context "$context" --namespace "$namespace")

if ! "${kubectl_for_project[@]}" get secret redis-authentication >/dev/null 2>&1; then
  printf '%s' "$(openssl rand -hex 24)" |
    "${kubectl_for_project[@]}" create secret generic redis-authentication --from-file=redis-password=/dev/stdin
fi

"${helm_for_project[@]}" upgrade --install redis oci://registry-1.docker.io/bitnamicharts/redis \
  --version 22.0.7 -f kubernetes/application/redis-values.yaml --wait --timeout 5m

overlay=$(mktemp -d)
trap 'rm -rf "$overlay"' EXIT
cp kubernetes/application/application.yaml "$overlay/"
cat > "$overlay/kustomization.yaml" <<CONFIG
resources:
  - application.yaml
images:
  - name: go-stream-analytics
    newName: ${image%:*}
    newTag: ${image##*:}
CONFIG
"${kubectl_for_project[@]}" apply -k "$overlay"
"${kubectl_for_project[@]}" rollout status deployment/go-stream-analytics --timeout=120s

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
"${helm_for_project[@]}" upgrade --install prometheus prometheus-community/prometheus \
  --version 31.0.0 -f kubernetes/monitoring/prometheus-values.yaml --wait --timeout 5m

"${kubectl_for_project[@]}" create configmap grafana-dashboards \
  --from-file=kubernetes/monitoring/dashboards --dry-run=client -o yaml |
  "${kubectl_for_project[@]}" apply -f -
"${kubectl_for_project[@]}" apply -f kubernetes/monitoring/grafana.yaml
"${kubectl_for_project[@]}" rollout status deployment/grafana --timeout=120s
