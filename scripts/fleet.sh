#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cluster=robofleet
node_image=kindest/node:v1.32.2@sha256:142f543559cc55d64e1ab9341df08e5ced84bd2e893736da8f51320f26f5950b
context=${KUBE_CONTEXT:-kind-robofleet}
namespace=${KUBE_NAMESPACE:-robofleet}
image=${IMAGE:-robofleet:local}
kube=(kubectl --context "$context" --namespace "$namespace" --request-timeout=15s)
selector=app.kubernetes.io/name=robofleet

case "${1:-}" in
  deploy|scale)
    replicas=${2:-1}
    [[ "$replicas" =~ ^(0|[1-9][0-9]*)$ ]] || { echo "Use a nonnegative replica count." >&2; exit 2; }
    if [[ "$1" == deploy ]]; then
      if [[ -z "${KUBE_CONTEXT:-}" ]]; then
        command -v kind >/dev/null || { echo "Install kind or set KUBE_CONTEXT and IMAGE." >&2; exit 2; }
        platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
        if ! kind get clusters | grep -Fxq "$cluster"; then
          kind create cluster --name "$cluster" --image "$node_image" --wait 90s
        fi
        image_id=$(docker build --platform "$platform" --load --quiet .)
        image="robofleet:local-${image_id#sha256:}"
        docker tag "$image_id" "$image"
        kind load docker-image "$image" --name "$cluster"
        if ! "${kube[@]}" get namespace "$namespace" >/dev/null 2>&1; then
          "${kube[@]}" create namespace "$namespace"
        fi
      fi
      "${kube[@]}" apply -f k8s/config.yaml
      kubectl set image --local -f k8s/fleet.yaml "robot=$image" -o json |
        python3 -c 'import json,sys; d=json.load(sys.stdin); d["spec"]["replicas"]=int(sys.argv[1]); json.dump(d,sys.stdout)' "$replicas" |
        "${kube[@]}" apply -f -
    else
      "${kube[@]}" scale deployment/robofleet --replicas "$replicas"
    fi
    "${kube[@]}" rollout status deployment/robofleet --timeout=120s --request-timeout=0
    ;;
  monitor)
    "${kube[@]}" get deployment,pods -l "$selector" -o wide
    ;;
  teardown)
    if [[ "${2:-}" == --cluster ]]; then
      [[ -z "${KUBE_CONTEXT:-}" ]] || { echo "Cluster teardown is only for the dedicated kind cluster." >&2; exit 2; }
      kind delete cluster --name "$cluster"
    else
      "${kube[@]}" delete deployment/robofleet configmap/robofleet --ignore-not-found
    fi
    ;;
  *)
    echo "Usage: $0 {deploy [replicas]|scale [replicas]|monitor|teardown [--cluster]}" >&2
    exit 2
    ;;
esac
