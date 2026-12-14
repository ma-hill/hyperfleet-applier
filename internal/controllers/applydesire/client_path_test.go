package applydesire

import (
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	desireclient "github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/memory"
)

// newGatewayFixture builds a desire store gateway test double plus a client
// pointed at it, mirroring the pattern in pkg/desire/client and
// cmd/partition_test.
func newGatewayFixture(t *testing.T, handler http.HandlerFunc) *desireclient.Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	cfg := desireclient.Config{
		Partition:    testManagementCluster,
		GatewayURL:   server.URL,
		TokenFile:    filepath.Join(dir, "token"),
		CABundleFile: filepath.Join(dir, "ca.pem"),
	}
	require.NoError(t, os.WriteFile(cfg.TokenFile, []byte("projected"), 0o600))
	ca := pemEncode(t, server.Certificate().Raw)
	require.NoError(t, os.WriteFile(cfg.CABundleFile, ca, 0o600))
	c, err := desireclient.New(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

// TestRunOnce_ClientPathAppliesFromGetAndWritesStatusToGateway covers the
// HYPERFLEET-1839 reference-only list path end to end: the pass lists
// references, fetches the full record, applies the kubeContent from the GET
// response (a reference alone never triggers an apply), and writes the
// resulting status back to the same gateway - not to a status store.
func TestRunOnce_ClientPathAppliesFromGetAndWritesStatusToGateway(t *testing.T) {
	id := applyIdentity("", "configmaps", defaultNamespace, "cm-gateway")
	content := newConfigMapContent(t, id.Name, id.Namespace, map[string]string{"k": "v"})
	version := int64(5)

	var (
		mu           sync.Mutex
		gotStatusPut bool
		putStatus    desire.Status
		putVersion   int64
	)
	dyn := newFakeDynamicClient(t, newConfigMapObject(id.Name, id.Namespace))

	c := newGatewayFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/desires"):
			// Reference-only list: no kubeContent, just the identity + version.
			sendGatewayJSON(w, map[string]any{
				"items": []any{gatewayReference(id, version)},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, ":"+id.Name):
			// Full record arrives via GET; the manifest only exists here.
			record := gatewayReference(id, version)
			record["id"] = string(id.Type) + "::configmaps:" + id.Namespace + ":" + id.Name
			record["owner"] = "system:adapter"
			record["resource_id"] = "clusters/123"
			record["generation"] = 1
			record["kubeContent"] = content
			sendGatewayJSON(w, record)
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/status"):
			mu.Lock()
			defer mu.Unlock()
			gotStatusPut = true
			var body struct {
				Status  desire.Status `json:"status"`
				Version int64         `json:"version"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			putStatus, putVersion = body.Status, body.Version
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected gateway request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})

	r := New(memory.New(), memory.New(), dyn, newTestMapper(), testManagementCluster, c)
	require.NoError(t, r.RunOnce(t.Context()))

	// The GET response's kubeContent was applied.
	require.Equal(t, 1, countApplyPatchActions(dyn.Actions(), configMapGVR),
		"the record fetched by GET must be applied")

	// The status landed on the gateway, with the GET record's version as CAS.
	mu.Lock()
	defer mu.Unlock()
	require.True(t, gotStatusPut, "status must be written to the gateway, not a status store")
	require.Equal(t, version, putVersion)
	require.Len(t, putStatus.Conditions, 1)
	require.Equal(t, desire.ReasonApplied, putStatus.Conditions[0].Reason,
		"condition message: %s", putStatus.Conditions[0].Message)
	require.Equal(t, int64(1), putStatus.Conditions[0].ObservedGeneration)
}

// newTestMapper is defined in controller_test.go.

// gatewayReference builds the reference-fields shape shared by list items
// and full records: identity plus the record version, no content or status.
func gatewayReference(id desire.Identity, version int64) map[string]any {
	return map[string]any{
		"type": id.Type, "group": id.Group, "resource": id.Resource,
		"namespace": id.Namespace, "name": id.Name, "version": version,
	}
}

func sendGatewayJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		panic(err)
	}
}

func pemEncode(t *testing.T, der []byte) []byte {
	t.Helper()
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
