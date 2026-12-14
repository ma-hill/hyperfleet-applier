package deletedesire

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	desireclient "github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/memory"
)

const gatewayTestManagementCluster = "test-cluster"

// newGatewayFixture builds a desire store gateway test double plus a client
// pointed at it, mirroring the pattern in pkg/desire/client and
// cmd/partition_test.
func newGatewayFixture(t *testing.T, handler http.HandlerFunc) *desireclient.Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	cfg := desireclient.Config{
		Partition:    gatewayTestManagementCluster,
		GatewayURL:   server.URL,
		TokenFile:    filepath.Join(dir, "token"),
		CABundleFile: filepath.Join(dir, "ca.pem"),
	}
	require.NoError(t, os.WriteFile(cfg.TokenFile, []byte("projected"), 0o600))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(cfg.CABundleFile, ca, 0o600))
	c, err := desireclient.New(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

// TestRunOnce_ClientPathDeletesFromGetAndWritesStatusToGateway covers the
// HYPERFLEET-1839 reference-only list path: the pass lists DeleteDesire
// references, fetches the full record, uses it to drive the delete, and
// writes the resulting status back to the same gateway - not to a status
// store.
func TestRunOnce_ClientPathDeletesFromGetAndWritesStatusToGateway(t *testing.T) {
	id := desire.Identity{ManagementCluster: gatewayTestManagementCluster, Type: desire.TypeDelete,
		Resource: configMapsType, Namespace: metav1.NamespaceDefault, Name: "cm-gateway"}
	version := int64(3)

	var (
		mu           sync.Mutex
		gotStatusPut bool
		putStatus    desire.Status
		putVersion   int64
	)
	// No seeded object: the target is already absent, so executeDelete's
	// first GET returns NotFound and the desire completes as Deleted.
	dyn := newFakeDynamicClient(t)

	c := newGatewayFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/desires"):
			sendGatewayJSON(w, map[string]any{
				"items": []any{gatewayReference(id, version)},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, ":"+id.Name):
			record := gatewayReference(id, version)
			record["id"] = string(id.Type) + "::configmaps:" + id.Namespace + ":" + id.Name
			record["owner"] = "system:adapter"
			record["resource_id"] = "clusters/123"
			record["generation"] = 1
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

	dr := New(memory.New(), memory.New(), dyn, newTestMapper(), gatewayTestManagementCluster, c)
	require.NoError(t, dr.RunOnce(t.Context()))

	mu.Lock()
	defer mu.Unlock()
	require.True(t, gotStatusPut, "status must be written to the gateway, not a status store")
	require.Equal(t, version, putVersion)
	require.Len(t, putStatus.Conditions, 1)
	require.Equal(t, desire.ReasonDeleted, putStatus.Conditions[0].Reason,
		"condition message: %s", putStatus.Conditions[0].Message)
	require.Equal(t, int64(1), putStatus.Conditions[0].ObservedGeneration)
}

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
