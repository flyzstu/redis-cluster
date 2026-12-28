#!/usr/bin/env bash
# e2e.sh — runs the end-to-end suite against kind or k3d.
#
# Behaviour:
#   * picks the cluster tool from $E2E_CLUSTER_TOOL when set, otherwise
#     prefers kind (if installed) and falls back to k3d;
#   * creates the cluster named by $E2E_CLUSTER_NAME if it does not exist;
#   * exports E2E_CLUSTER_TOOL / E2E_CLUSTER_NAME so the Go suite can load
#     the operator image into the right vendor;
#   * runs `go test ./test/e2e/...` with a generous timeout.
set -euo pipefail

CLUSTER_NAME="${E2E_CLUSTER_NAME:-redis-operator-e2e}"

tool="${E2E_CLUSTER_TOOL:-}"
if [[ -z "$tool" ]]; then
  if command -v kind >/dev/null 2>&1; then
    tool=kind
  elif command -v k3d >/dev/null 2>&1; then
    tool=k3d
  else
    echo "error: neither kind nor k3d is installed" >&2
    exit 1
  fi
fi

case "$tool" in
  kind)
    if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
      echo "creating kind cluster '$CLUSTER_NAME'..."
      kind create cluster --name "$CLUSTER_NAME" --wait 180s
    fi
    kubectl config use-context "kind-$CLUSTER_NAME" >/dev/null
    ;;
  k3d)
    if ! k3d cluster list -o json 2>/dev/null | grep -q "\"name\":\"$CLUSTER_NAME\""; then
      echo "creating k3d cluster '$CLUSTER_NAME'..."
      k3d cluster create "$CLUSTER_NAME" --wait
    fi
    kubectl config use-context "k3d-$CLUSTER_NAME" >/dev/null
    ;;
  *)
    echo "error: unknown cluster tool '$tool' (expected kind or k3d)" >&2
    exit 1
    ;;
esac

export E2E_CLUSTER_TOOL="$tool"
export E2E_CLUSTER_NAME="$CLUSTER_NAME"

echo "running e2e tests against $tool cluster '$CLUSTER_NAME'"
exec go test ./test/e2e/... -v -timeout 60m -count=1
