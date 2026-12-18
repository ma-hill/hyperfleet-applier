#!/usr/bin/env bash
set -euo pipefail

CHART_DIR="${CHART_DIR:-charts}"
RELEASE_NAME="${RELEASE_NAME:-test-release}"

HELM="${HELM:-helm}"
KUBECONFORM="${KUBECONFORM:-kubeconform}"
YQ="${YQ:-yq}"

KUBECONFORM_FLAGS=(
  -strict
  -kubernetes-version 1.30.0
  -schema-location default
)

DEFAULT_SETS=(
  --set image.registry=quay.io
  --set image.repository=openshift-hyperfleet/hyperfleet-applier
  --set image.tag=test
  --set config.managementCluster=test-cluster
  --set config.pollInterval=5s
  --set config.redis.url=redis://redis:6379/0
)

PASSED=0
FAILED=0
SCENARIO_FAILED=0

render() {
  # HELM may be a multi-word command (e.g. go tool -modfile=tools/go.mod helm)
  # shellcheck disable=SC2086
  $HELM template "$RELEASE_NAME" "$CHART_DIR" "${DEFAULT_SETS[@]}" "$@"
}

kubeconform_validate() {
  # KUBECONFORM may be a multi-word command (e.g. go tool -modfile=tools/go.mod kubeconform)
  # shellcheck disable=SC2086
  $KUBECONFORM "${KUBECONFORM_FLAGS[@]}" "$@"
}

run_test() {
  SCENARIO_FAILED=0
  echo ""
  echo "Testing $1..."
}

pass() {
  if [ "$SCENARIO_FAILED" -eq 0 ]; then
    echo "  ✓ $1"
    PASSED=$((PASSED + 1))
  fi
}

fail() {
  echo "  ✗ FAIL: $1"
  FAILED=$((FAILED + 1))
  SCENARIO_FAILED=1
}

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "Testing Helm charts..."
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# ─── Lint ─────────────────────────────────────────────────────────────

run_test "helm lint"
# shellcheck disable=SC2086
if ! $HELM lint "$CHART_DIR" "${DEFAULT_SETS[@]}" --set rbac.devModeWildcard=true; then
  fail "helm lint failed"
fi

pass "helm lint"


# ─── ConfigMap validation ─────────────────────────────────────────────
#
# Rendering and schema tests live in charts/tests/ (helm unittest).
# This test validates that the rendered config.yaml is accepted by the
# applier's own config parser — something helm-unittest cannot do.

TMPFILES=()
cleanup() { rm -f "${TMPFILES[@]}"; }
trap cleanup EXIT

OVERRIDE_FILE=$(mktemp -t override-XXXXXX).yaml
TMPFILES+=("$OVERRIDE_FILE")
cat > "$OVERRIDE_FILE" <<'YAML'
management_cluster: override-cluster
poll_interval: 10s
discovery_refresh_interval: 5m
log:
  level: debug
  format: json
  output: stdout
clients:
  redis:
    url: redis://custom:6379/0
YAML

run_test "rendered config.yaml passes Go validation"

CONFIG_YAML=$(render --set rbac.devModeWildcard=true -s templates/configmap.yaml | $YQ '.data["config.yaml"]')

TMPCONFIG=$(mktemp -t helm-config-XXXXXX).yaml
TMPFILES+=("$TMPCONFIG")
echo "$CONFIG_YAML" > "$TMPCONFIG"

APPLIER_BIN=$(mktemp -t helm-applier-XXXXXX)
TMPFILES+=("$APPLIER_BIN")
make build BINARY_PATH="$APPLIER_BIN"

if ! "$APPLIER_BIN" config-dump --config "$TMPCONFIG" > /dev/null 2>&1; then
  fail "rendered config.yaml failed Go validation: $("$APPLIER_BIN" config-dump --config "$TMPCONFIG" 2>&1)"
fi

if ! "$APPLIER_BIN" config-dump --config "$OVERRIDE_FILE" > /dev/null 2>&1; then
  fail "rendered config.yaml failed Go validation: $("$APPLIER_BIN" config-dump --config "$OVERRIDE_FILE" 2>&1)"
fi

pass "Rendered config.yaml passes Go validation"

# ─── Kubeconform schema validation ────────────────────────────────────

run_test "rendered manifests pass Kubernetes schema validation (devModeWildcard)"

if ! render --set rbac.devModeWildcard=true | kubeconform_validate; then
  fail "kubeconform schema validation failed"
fi

pass "Rendered manifests pass Kubernetes schema validation (devModeWildcard)"

run_test "rendered manifests pass Kubernetes schema validation (explicit allowlist)"

if ! render --set-json 'rbac.allowlist=[{"apiGroups":[""],"resources":["configmaps"]}]' | kubeconform_validate; then
  fail "kubeconform schema validation failed"
fi

pass "Rendered manifests pass Kubernetes schema validation (explicit allowlist)"

# ─── Summary ──────────────────────────────────────────────────────────

echo ""
if [ "$FAILED" -gt 0 ]; then
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "FAILED: $FAILED test(s) failed, $PASSED passed"
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  exit 1
fi

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "All Helm chart tests passed! ($PASSED tests)"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
