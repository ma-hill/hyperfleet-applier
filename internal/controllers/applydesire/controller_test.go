package applydesire

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/desiretest"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/memory"
)

const (
	testManagementCluster     = "test-cluster"
	rbacGroup                 = "rbac.authorization.k8s.io"
	defaultNamespace          = "default"
	fieldAPIVersion           = "apiVersion"
	fieldMetadata             = "metadata"
	fieldName                 = "name"
	fieldNamespace            = "namespace"
	fieldKind                 = "kind"
	kindConfigMap             = "ConfigMap"
	resourceConfigMapSingular = "configmap"
)

// ---- fixtures & helpers -----------------------------------------------

var (
	configMapGVK = schema.GroupVersionKind{Group: "", Version: "v1", Kind: kindConfigMap}
	configMapGVR = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "configmaps"}

	clusterRoleGVK = schema.GroupVersionKind{Group: rbacGroup, Version: "v1", Kind: "ClusterRole"}
	clusterRoleGVR = schema.GroupVersionResource{Group: rbacGroup, Version: "v1", Resource: "clusterroles"}
)

// newTestMapper returns a RESTMapper that knows about a namespaced ConfigMap
// and a cluster-scoped ClusterRole, matching real Kubernetes RESTMapping
// behavior for those two kinds.
func newTestMapper() meta.RESTMapper {
	dm := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		{Group: "", Version: "v1"},
		{Group: rbacGroup, Version: "v1"},
	})
	dm.AddSpecific(
		configMapGVK,
		configMapGVR,
		schema.GroupVersionResource{Group: "", Version: "v1", Resource: resourceConfigMapSingular},
		meta.RESTScopeNamespace,
	)
	dm.AddSpecific(
		clusterRoleGVK,
		clusterRoleGVR,
		schema.GroupVersionResource{Group: rbacGroup, Version: "v1", Resource: "clusterrole"},
		meta.RESTScopeRoot,
	)
	return dm
}

// unrecoverableMappingMapper always returns NoMatchError from RESTMapping to
// exercise the permanent mapping-failure path in applyToCluster.
type unrecoverableMappingMapper struct {
	*meta.DefaultRESTMapper
}

func newUnrecoverableMappingMapper() meta.RESTMapper {
	return &unrecoverableMappingMapper{
		DefaultRESTMapper: meta.NewDefaultRESTMapper(nil),
	}
}

func (m *unrecoverableMappingMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	return nil, &meta.NoKindMatchError{GroupKind: gk}
}

// newFakeScheme registers concrete ConfigMap and ClusterRole types for test seeding.
// The fake tracker's Apply path uses StrategicMergePatch with the stored object's Go
// type as the merge schema; bare Unstructured lacks patch struct tags, so SSA apply
// against fake configmaps/clusterroles fails without concrete seeded types.
func newFakeScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("register corev1: %v", err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatalf("register rbacv1: %v", err)
	}
	return scheme
}

// newFakeDynamicClient builds a fake dynamic client seeded with objs,
// preserving their concrete Go types (see newFakeScheme).
func newFakeDynamicClient(t *testing.T, objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(newFakeScheme(t), nil, objs...)
}

func newConfigMapObject(name, namespace string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
	}
}

func newConfigMapContent(t *testing.T, name, namespace string, data map[string]string) json.RawMessage {
	t.Helper()
	dataAny := map[string]interface{}{}
	for k, v := range data {
		dataAny[k] = v
	}
	raw, err := json.Marshal(map[string]interface{}{
		fieldAPIVersion: "v1",
		fieldKind:       kindConfigMap,
		fieldMetadata: map[string]interface{}{
			fieldName:      name,
			fieldNamespace: namespace,
		},
		"data": dataAny,
	})
	if err != nil {
		t.Fatalf("marshal configmap content: %v", err)
	}
	return raw
}

// newConfigMapContentNoNamespace builds a ConfigMap manifest whose metadata
// omits "namespace" entirely, to exercise applyToCluster applying in
// d.Identity.Namespace when the manifest does not name one.
func newConfigMapContentNoNamespace(t *testing.T, name string, data map[string]string) json.RawMessage {
	t.Helper()
	dataAny := map[string]interface{}{}
	for k, v := range data {
		dataAny[k] = v
	}
	raw, err := json.Marshal(map[string]interface{}{
		fieldAPIVersion: "v1",
		fieldKind:       kindConfigMap,
		fieldMetadata: map[string]interface{}{
			fieldName: name,
		},
		"data": dataAny,
	})
	if err != nil {
		t.Fatalf("marshal configmap content: %v", err)
	}
	return raw
}

func newClusterRoleObject(name string) *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
}

func newClusterRoleContent(t *testing.T, name string) json.RawMessage {
	t.Helper()
	return newClusterRoleContentWithNamespace(t, name, "")
}

// newClusterRoleContentWithNamespace builds a ClusterRole manifest, optionally
// including metadata.namespace to exercise cluster-scoped pre-check behavior.
func newClusterRoleContentWithNamespace(t *testing.T, name, namespace string) json.RawMessage {
	t.Helper()
	metadata := map[string]interface{}{
		fieldName: name,
	}
	if namespace != "" {
		metadata[fieldNamespace] = namespace
	}
	raw, err := json.Marshal(map[string]interface{}{
		fieldAPIVersion: rbacGroup + "/v1",
		fieldKind:       "ClusterRole",
		fieldMetadata:   metadata,
		"rules":         []interface{}{},
	})
	if err != nil {
		t.Fatalf("marshal clusterrole content: %v", err)
	}
	return raw
}

func applyIdentity(group, resource, namespace, name string) desire.Identity {
	return desire.Identity{
		ManagementCluster: testManagementCluster,
		Type:              desire.TypeApply,
		Group:             group,
		Resource:          resource,
		Namespace:         namespace,
		Name:              name,
	}
}

func seedApplyDesire(
	t *testing.T, store desire.SpecStore, id desire.Identity, owner string, content json.RawMessage,
) desire.ApplyDesire {
	t.Helper()
	d, err := store.CreateApplyDesire(context.Background(), desire.ApplyDesire{
		Identity: id,
		Owner:    owner,
		Spec:     desire.ApplySpec{KubeContent: content},
	})
	if err != nil {
		t.Fatalf("CreateApplyDesire(%+v): %v", id, err)
	}
	return d
}

func requireApplyCondition(
	t *testing.T, d desire.ApplyDesire, wantStatus metav1.ConditionStatus, wantReason string, wantObservedGeneration int64,
) {
	t.Helper()
	c := findCondition(d.Status, desire.TypeSuccessful)
	if c == nil || c.Status != wantStatus || c.Reason != wantReason ||
		c.ObservedGeneration != wantObservedGeneration {
		t.Fatalf("Successful condition = %+v, want Status=%s Reason=%q ObservedGeneration=%d",
			c, wantStatus, wantReason, wantObservedGeneration)
	}
}

func findPatchAction(actions []k8stesting.Action, gvr schema.GroupVersionResource) *k8stesting.PatchActionImpl {
	var found *k8stesting.PatchActionImpl
	for _, a := range actions {
		p, ok := a.(k8stesting.PatchActionImpl)
		if !ok {
			continue
		}
		if p.GetPatchType() != types.ApplyPatchType {
			continue
		}
		if p.GetResource() != gvr {
			continue
		}
		pCopy := p
		found = &pCopy
	}
	return found
}

func countApplyPatchActions(actions []k8stesting.Action, gvr schema.GroupVersionResource) int {
	n := 0
	for _, a := range actions {
		p, ok := a.(k8stesting.PatchActionImpl)
		if !ok {
			continue
		}
		if p.GetPatchType() != types.ApplyPatchType {
			continue
		}
		if p.GetResource() != gvr {
			continue
		}
		n++
	}
	return n
}

func countActions(actions []k8stesting.Action, verb string, gvr schema.GroupVersionResource) int {
	n := 0
	for _, a := range actions {
		if a.GetVerb() != verb {
			continue
		}
		if a.GetResource() != gvr {
			continue
		}
		n++
	}
	return n
}

// ---- client wrappers used to observe / inject write behavior ------------

// conflictingStatusClient fails the first N status writes with a version
// conflict, then delegates.
type conflictingStatusClient struct {
	*desiretest.Client
	remainingConflicts int
}

func (c *conflictingStatusClient) WriteApplyStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	if c.remainingConflicts > 0 {
		c.remainingConflicts--
		return desire.ErrVersionConflict
	}
	return c.Client.WriteApplyStatus(ctx, id, status, version)
}

// erroringStatusClient fails the status write for one identity with a
// non-version-conflict error, exercising reconcileOne's status-write error arm.
type erroringStatusClient struct {
	*desiretest.Client
	err    error
	failID desire.Identity
}

func (e *erroringStatusClient) WriteApplyStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	if id == e.failID {
		return e.err
	}
	return e.Client.WriteApplyStatus(ctx, id, status, version)
}

// specBumpOnStatusConflictClient simulates a version race where the store
// moves forward (new manifest, bumped Version) while a reconcile pass still
// holds its fetched snapshot: apply runs against the fetched manifest, then
// the status CAS fails.
type specBumpOnStatusConflictClient struct {
	*desiretest.Client
	spec         desire.SpecStore
	owner        string
	newSpec      desire.ApplySpec
	conflictOnce bool
}

func (s *specBumpOnStatusConflictClient) WriteApplyStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	if s.conflictOnce {
		return s.Client.WriteApplyStatus(ctx, id, status, version)
	}
	s.conflictOnce = true

	cur, err := s.spec.GetApplyDesire(ctx, id)
	if err != nil {
		return err
	}
	if _, err := s.spec.UpdateApplyDesireSpec(ctx, id, s.newSpec, s.owner, cur.Version); err != nil {
		return err
	}
	return desire.ErrVersionConflict
}

// countingStatusClient counts status writes.
type countingStatusClient struct {
	*desiretest.Client
	updateCalls int
}

func (c *countingStatusClient) WriteApplyStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	c.updateCalls++
	return c.Client.WriteApplyStatus(ctx, id, status, version)
}

// ---- tests ---------------------------------------------------------------

func TestRunOnce_AppliesNamespacedResourceSuccessfully(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-1", defaultNamespace))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-1")
	content := newConfigMapContent(t, "cm-1", defaultNamespace, map[string]string{"key": "value"})
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Status != metav1.ConditionTrue || c.Reason != desire.ReasonApplied {
		t.Errorf("condition = %+v, want Status=True Reason=%q", c, desire.ReasonApplied)
	}
	if c.ObservedGeneration != got.Generation {
		t.Errorf("observed generation = %d, want desire generation %d", c.ObservedGeneration, got.Generation)
	}

	patch := findPatchAction(dyn.Actions(), configMapGVR)
	if patch == nil {
		t.Fatalf("no SSA apply patch action recorded against %v; actions=%v", configMapGVR, dyn.Actions())
	}
	if patch.GetNamespace() != defaultNamespace {
		t.Errorf("patch namespace = %q, want %q", patch.GetNamespace(), defaultNamespace)
	}
	if patch.PatchOptions.FieldManager != "hyperfleet-applier" {
		t.Errorf("PatchOptions.FieldManager = %q, want %q", patch.PatchOptions.FieldManager, "hyperfleet-applier")
	}
	if patch.PatchOptions.Force == nil || !*patch.PatchOptions.Force {
		t.Errorf("PatchOptions.Force = %v, want a pointer to true", patch.PatchOptions.Force)
	}
	if got := countActions(dyn.Actions(), "get", configMapGVR); got != 0 {
		t.Errorf("get actions against %v = %d, want 0 (Applied must not imply a post-apply read)", configMapGVR, got)
	}
}

func TestRunOnce_AppliesClusterScopedResourceSuccessfully(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newClusterRoleObject("cr-1"))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity(rbacGroup, "clusterroles", "", "cr-1")
	seedApplyDesire(t, store, id, "owner-1", newClusterRoleContent(t, "cr-1"))

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != desire.ReasonApplied {
		t.Fatalf("condition = %+v, want Status=True Reason=%q", c, desire.ReasonApplied)
	}

	patch := findPatchAction(dyn.Actions(), clusterRoleGVR)
	if patch == nil {
		t.Fatalf("no SSA apply patch action recorded against %v; actions=%v", clusterRoleGVR, dyn.Actions())
	}
	if patch.GetNamespace() != "" {
		t.Errorf("patch namespace = %q, want empty for a cluster-scoped resource", patch.GetNamespace())
	}
}

// TestRunOnce_ManifestMissingKindFailsToUnmarshal covers the
// json.Unmarshal-error branch of applyToCluster: a manifest missing "kind"
// fails *unstructured.Unstructured's own UnmarshalJSON (which requires Kind),
// before the apiVersion/kind/name precheck ever runs. See
// TestRunOnce_IncompleteManifestGetsPreCheckFailedStatus for the
// precheck branch itself (valid-but-incomplete manifests that unmarshal
// cleanly).
func TestRunOnce_ManifestMissingKindFailsToUnmarshal(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t)
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	// Valid JSON, but missing "kind" -- store.Validate() only requires
	// non-empty valid JSON, so this is a reachable "malformed manifest"
	// shape. Syntactically invalid JSON cannot be seeded here because
	// store validation rejects it at Create time.
	badContent, marshalErr := json.Marshal(map[string]interface{}{
		fieldAPIVersion: "v1",
		fieldMetadata: map[string]interface{}{
			fieldName:      "cm-bad",
			fieldNamespace: defaultNamespace,
		},
	})
	if marshalErr != nil {
		t.Fatalf("marshal bad content: %v", marshalErr)
	}

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-bad")
	seedApplyDesire(t, store, id, "owner-1", badContent)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil (a malformed desire must not abort the tick)", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Status != metav1.ConditionFalse {
		t.Errorf("Status = %v, want %v", c.Status, metav1.ConditionFalse)
	}
	if c.Reason != desire.ReasonPreCheckFailed {
		t.Errorf("Reason = %q, want %q", c.Reason, desire.ReasonPreCheckFailed)
	}
	if c.ObservedGeneration != got.Generation {
		t.Errorf("observed generation = %d, want desire generation %d", c.ObservedGeneration, got.Generation)
	}
	const wantSubstring = "missing kind"
	if !strings.Contains(c.Message, wantSubstring) {
		t.Errorf("Message = %q, want it to contain %q", c.Message, wantSubstring)
	}

	if patch := findPatchAction(dyn.Actions(), configMapGVR); patch != nil {
		t.Errorf("malformed manifest should never reach the dynamic client, but got patch action: %+v", patch)
	}
}

// TestRunOnce_IncompleteManifestGetsPreCheckFailedStatus covers the
// apiVersion/kind/name precheck in applyToCluster directly: manifests that
// unmarshal into *unstructured.Unstructured without error (unlike a
// missing-kind manifest, which fails unmarshal itself -- see
// TestRunOnce_ManifestMissingKindFailsToUnmarshal) but are still missing
// a field the precheck requires.
func TestRunOnce_IncompleteManifestGetsPreCheckFailedStatus(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t)
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	content, marshalErr := json.Marshal(map[string]interface{}{
		fieldAPIVersion: "v1",
		fieldKind:       kindConfigMap,
		fieldMetadata: map[string]interface{}{
			fieldNamespace: defaultNamespace,
		},
	})
	if marshalErr != nil {
		t.Fatalf("marshal content: %v", marshalErr)
	}

	obj := &unstructured.Unstructured{}
	if err := json.Unmarshal(content, obj); err != nil {
		t.Fatalf("fixture must unmarshal cleanly to exercise the precheck branch, got: %v", err)
	}

	const idName = "cm-no-name"
	id := applyIdentity("", "configmaps", defaultNamespace, idName)
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil (an incomplete desire must not abort the tick)", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Status != metav1.ConditionFalse {
		t.Errorf("Status = %v, want %v", c.Status, metav1.ConditionFalse)
	}
	if c.Reason != desire.ReasonPreCheckFailed {
		t.Errorf("Reason = %q, want %q", c.Reason, desire.ReasonPreCheckFailed)
	}
	if c.Message == "" {
		t.Errorf("Message is empty, want a useful diagnostic")
	}

	if patch := findPatchAction(dyn.Actions(), configMapGVR); patch != nil {
		t.Errorf("incomplete manifest should never reach the dynamic client, but got patch action: %+v", patch)
	}
}

// TestRunOnce_MismatchedIdentityGetsPreCheckFailed proves that a desire
// whose KubeContent targets a different object than Identity is refused before
// any kube-apiserver call: the store does not cross-check those fields, so
// this is a reachable apply-time shape.
func TestRunOnce_MismatchedIdentityGetsPreCheckFailed(t *testing.T) {
	cases := []struct {
		name    string
		id      desire.Identity
		content func(t *testing.T) json.RawMessage
		patchOn schema.GroupVersionResource
	}{
		{
			name: "name",
			id:   applyIdentity("", "configmaps", defaultNamespace, "cm-id"),
			content: func(t *testing.T) json.RawMessage {
				return newConfigMapContent(t, "cm-manifest", defaultNamespace, map[string]string{"k": "v"})
			},
			patchOn: configMapGVR,
		},
		{
			name: "namespace",
			id:   applyIdentity("", "configmaps", defaultNamespace, "cm-ns"),
			content: func(t *testing.T) json.RawMessage {
				return newConfigMapContent(t, "cm-ns", "other-ns", map[string]string{"k": "v"})
			},
			patchOn: configMapGVR,
		},
		{
			name: "empty identity namespace",
			id:   applyIdentity("", "configmaps", "", "cm-empty-ns"),
			content: func(t *testing.T) json.RawMessage {
				return newConfigMapContentNoNamespace(t, "cm-empty-ns", map[string]string{"k": "v"})
			},
			patchOn: configMapGVR,
		},
		{
			name: "gvr",
			id:   applyIdentity("", "secrets", defaultNamespace, "cm-gvr"),
			content: func(t *testing.T) json.RawMessage {
				return newConfigMapContent(t, "cm-gvr", defaultNamespace, map[string]string{"k": "v"})
			},
			patchOn: configMapGVR,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dyn := newFakeDynamicClient(t)
			store := memory.New()
			dc := desiretest.New(store, testManagementCluster)
			r := New(dc, dyn, newTestMapper(), testManagementCluster)

			seedApplyDesire(t, store, tc.id, "owner-1", tc.content(t))

			if err := r.RunOnce(ctx); err != nil {
				t.Fatalf("RunOnce() error = %v, want nil (a mismatched desire must not abort the tick)", err)
			}

			got, err := store.GetApplyDesire(ctx, tc.id)
			if err != nil {
				t.Fatalf("GetApplyDesire: %v", err)
			}
			c := findCondition(got.Status, desire.TypeSuccessful)
			if c == nil {
				t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
			}
			if c.Status != metav1.ConditionFalse {
				t.Errorf("Status = %v, want %v", c.Status, metav1.ConditionFalse)
			}
			if c.Reason != desire.ReasonPreCheckFailed {
				t.Errorf("Reason = %q, want %q", c.Reason, desire.ReasonPreCheckFailed)
			}
			if !strings.Contains(c.Message, "does not match identity") &&
				!strings.Contains(c.Message, "identity namespace must not be empty") {
				t.Errorf("Message = %q, want it to mention an identity mismatch", c.Message)
			}

			if patch := findPatchAction(dyn.Actions(), tc.patchOn); patch != nil {
				t.Errorf("mismatched identity should never reach the dynamic client, but got patch action: %+v", patch)
			}
		})
	}
}

// TestRunOnce_ApplyErrorGetsKubeAPIErrorStatus proves the KubeAPIError
// arm of the condition contract is wired end to end: a real apiserver rejection
// (simulated via a fake-dynamic-client reactor) must result in
// Successful=False/KubeAPIError.
func TestRunOnce_ApplyErrorGetsKubeAPIErrorStatus(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-apierr", defaultNamespace))
	applyErr := errors.New("apiserver unavailable")
	dyn.PrependReactor("patch", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, applyErr
	})
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-apierr")
	content := newConfigMapContent(t, "cm-apierr", defaultNamespace, map[string]string{"k": "v"})
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil (an apply failure is recorded on status, not returned)", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Status != metav1.ConditionFalse {
		t.Errorf("Status = %v, want %v", c.Status, metav1.ConditionFalse)
	}
	if c.Reason != desire.ReasonKubeAPIError {
		t.Errorf("Reason = %q, want %q", c.Reason, desire.ReasonKubeAPIError)
	}
	if c.ObservedGeneration != got.Generation {
		t.Errorf("observed generation = %d, want desire generation %d", c.ObservedGeneration, got.Generation)
	}
	if !strings.Contains(c.Message, applyErr.Error()) {
		t.Errorf("Message = %q, want it to contain the underlying error text %q", c.Message, applyErr.Error())
	}
}

// TestRunOnce_CanceledContextBeforeApplyAborts proves that a context
// canceled before the pass reaches a desire aborts RunOnce with the
// context error and records nothing: cancellation is caller control flow, not a
// resource failure.
func TestRunOnce_CanceledContextBeforeApplyAborts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-cancel-before", defaultNamespace))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-cancel-before")
	seedApplyDesire(t, store, id, "owner-1",
		newConfigMapContent(t, "cm-cancel-before", defaultNamespace, map[string]string{"k": "v"}),
	)

	err := r.RunOnce(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce() error = %v, want it to wrap context.Canceled", err)
	}

	got, getErr := store.GetApplyDesire(context.Background(), id)
	if getErr != nil {
		t.Fatalf("GetApplyDesire: %v", getErr)
	}
	if len(got.Status.Conditions) != 0 {
		t.Errorf("status = %+v, want unchanged (empty): cancellation must not record a status", got.Status)
	}
	if patch := findPatchAction(dyn.Actions(), configMapGVR); patch != nil {
		t.Errorf("cancellation before apply must not reach SSA, got patch: %+v", patch)
	}
}

// TestRunOnce_ContextCanceledDuringApplyIsNotRecordedAsFailure proves that
// when the caller's context ends mid-apply, the applier aborts with the context
// error instead of overwriting the existing healthy status with KubeAPIError.
func TestRunOnce_ContextCanceledDuringApplyIsNotRecordedAsFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-cancel-during", defaultNamespace))
	dyn.PrependReactor("patch", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		cancel()
		return true, nil, context.Canceled
	})

	store := memory.New()
	id := applyIdentity("", "configmaps", defaultNamespace, "cm-cancel-during")
	seeded := seedApplyDesire(t, store, id, "owner-1",
		newConfigMapContent(t, "cm-cancel-during", defaultNamespace, map[string]string{"k": "v"}),
	)

	healthy := desire.Status{Conditions: []metav1.Condition{{
		Type:   desire.TypeSuccessful,
		Status: metav1.ConditionTrue,
		Reason: desire.ReasonApplied,
	}}}
	if _, err := store.UpdateApplyDesireStatus(context.Background(), id, healthy, seeded.Version); err != nil {
		t.Fatalf("seed healthy status: %v", err)
	}

	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)
	err := r.RunOnce(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunOnce() error = %v, want it to wrap context.Canceled", err)
	}

	got, getErr := store.GetApplyDesire(context.Background(), id)
	if getErr != nil {
		t.Fatalf("GetApplyDesire: %v", getErr)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != desire.ReasonApplied {
		t.Errorf(
			"status condition = %+v, want the pre-existing Successful=True/%q preserved (not overwritten with KubeAPIError)",
			c, desire.ReasonApplied,
		)
	}
}

func TestRunOnce_MalformedDesireDoesNotAbortOthers(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-good", defaultNamespace))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	goodID := applyIdentity("", "configmaps", defaultNamespace, "cm-good")
	goodContent := newConfigMapContent(t, "cm-good", defaultNamespace, map[string]string{"k": "v"})
	seedApplyDesire(t, store, goodID, "owner-1", goodContent)

	badContent, marshalErr := json.Marshal(map[string]interface{}{
		fieldAPIVersion: "v1",
		fieldMetadata:   map[string]interface{}{fieldName: "cm-bad2", fieldNamespace: defaultNamespace},
	})
	if marshalErr != nil {
		t.Fatalf("marshal bad content: %v", marshalErr)
	}
	badID := applyIdentity("", "configmaps", defaultNamespace, "cm-bad2")
	seedApplyDesire(t, store, badID, "owner-1", badContent)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	good, err := store.GetApplyDesire(ctx, goodID)
	if err != nil {
		t.Fatalf("GetApplyDesire(good): %v", err)
	}
	goodCond := findCondition(good.Status, desire.TypeSuccessful)
	if goodCond == nil || goodCond.Status != metav1.ConditionTrue || goodCond.Reason != desire.ReasonApplied {
		t.Errorf(
			"good desire condition = %+v, want Status=True Reason=%q (a sibling failure must not abort this one)",
			goodCond, desire.ReasonApplied,
		)
	}

	bad, err := store.GetApplyDesire(ctx, badID)
	if err != nil {
		t.Fatalf("GetApplyDesire(bad): %v", err)
	}
	badCond := findCondition(bad.Status, desire.TypeSuccessful)
	if badCond == nil || badCond.Status != metav1.ConditionFalse || badCond.Reason != desire.ReasonPreCheckFailed {
		t.Errorf("bad desire condition = %+v, want Status=False Reason=%q", badCond, desire.ReasonPreCheckFailed)
	}
}

func TestRunOnce_ToleratesStatusVersionConflict(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-cas", defaultNamespace))
	base := memory.New()
	status := &conflictingStatusClient{Client: desiretest.New(base, testManagementCluster), remainingConflicts: 1}
	r := New(status, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-cas")
	content := newConfigMapContent(t, "cm-cas", defaultNamespace, map[string]string{"k": "v"})
	seeded := seedApplyDesire(t, base, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf(
			"RunOnce() error = %v, want nil: a status CAS conflict on one pass must be tolerated, not surfaced as a crash",
			err,
		)
	}

	// The conflicting write never actually committed, so the underlying
	// record must be untouched, exactly as if this pass never ran a status
	// write -- the next real pass is expected to retry it.
	got, err := base.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	if got.Version != seeded.Version {
		t.Errorf("Version = %d, want unchanged %d after a tolerated CAS conflict", got.Version, seeded.Version)
	}
	if len(got.Status.Conditions) != 0 {
		t.Errorf("Status = %+v, want unchanged (empty) after a tolerated CAS conflict", got.Status)
	}

	if patch := findPatchAction(dyn.Actions(), configMapGVR); patch == nil {
		t.Fatal("expected SSA apply to run before the tolerated status CAS conflict, but no patch action was recorded")
	} else if patch.GetNamespace() != defaultNamespace {
		t.Errorf("patch namespace = %q, want %q", patch.GetNamespace(), defaultNamespace)
	}

	obj, getErr := dyn.Resource(configMapGVR).Namespace(defaultNamespace).Get(ctx, "cm-cas", metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("Get after reconcile with tolerated CAS conflict: %v", getErr)
	}
	val, found, nestedErr := unstructured.NestedString(obj.Object, "data", "k")
	if nestedErr != nil || !found {
		t.Fatalf("expected applied ConfigMap data.k, got found=%v err=%v obj=%+v", found, nestedErr, obj.Object)
	}
	if val != "v" {
		t.Errorf("data.k = %q, want %q: apply must complete before a failed status CAS", val, "v")
	}
}

// TestRunOnce_StatusWriteErrorDoesNotAbortOthers proves that a
// reconcileOne failure from a non-version-conflict status write is joined
// into the error RunOnce returns, without aborting sibling desires.
func TestRunOnce_StatusWriteErrorDoesNotAbortOthers(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t,
		newConfigMapObject("cm-good-status", defaultNamespace),
		newConfigMapObject("cm-status-err", defaultNamespace),
	)
	base := memory.New()
	statusErr := errors.New("status store unavailable")

	goodID := applyIdentity("", "configmaps", defaultNamespace, "cm-good-status")
	badID := applyIdentity("", "configmaps", defaultNamespace, "cm-status-err")

	status := &erroringStatusClient{Client: desiretest.New(base, testManagementCluster), failID: badID, err: statusErr}
	r := New(status, dyn, newTestMapper(), testManagementCluster)

	seedApplyDesire(t, base, goodID, "owner-1",
		newConfigMapContent(t, "cm-good-status", defaultNamespace, map[string]string{"k": "good"}),
	)
	seedApplyDesire(t, base, badID, "owner-1",
		newConfigMapContent(t, "cm-status-err", defaultNamespace, map[string]string{"k": "bad"}),
	)

	err := r.RunOnce(ctx)
	if err == nil {
		t.Fatal("RunOnce() error = nil, want a status write failure to be reported to the caller")
	}
	if !errors.Is(err, statusErr) {
		t.Errorf("RunOnce() error = %v, want it to wrap the underlying status store error %v", err, statusErr)
	}

	good, err := base.GetApplyDesire(ctx, goodID)
	if err != nil {
		t.Fatalf("GetApplyDesire(good): %v", err)
	}
	goodCond := findCondition(good.Status, desire.TypeSuccessful)
	if goodCond == nil || goodCond.Status != metav1.ConditionTrue || goodCond.Reason != desire.ReasonApplied {
		t.Errorf(
			"good desire condition = %+v, want Status=True Reason=%q (sibling must not be blocked)",
			goodCond, desire.ReasonApplied,
		)
	}

	bad, err := base.GetApplyDesire(ctx, badID)
	if err != nil {
		t.Fatalf("GetApplyDesire(bad): %v", err)
	}
	if len(bad.Status.Conditions) != 0 {
		t.Errorf("bad desire status = %+v, want unchanged (empty): status write failed after apply", bad.Status)
	}
	if got := countApplyPatchActions(dyn.Actions(), configMapGVR); got != 2 {
		t.Errorf("SSA apply patch count = %d, want 2 (both desires must reach apply before status write)", got)
	}
	obj, getErr := dyn.Resource(configMapGVR).Namespace(defaultNamespace).Get(ctx, "cm-status-err", metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("Get bad desire object after reconcile: %v", getErr)
	}
	val, found, nestedErr := unstructured.NestedString(obj.Object, "data", "k")
	if nestedErr != nil || !found {
		t.Fatalf("expected applied ConfigMap data.k on bad desire, got found=%v err=%v", found, nestedErr)
	}
	if val != "bad" {
		t.Errorf("data.k on bad desire = %q, want %q: apply must succeed even when status write fails", val, "bad")
	}
}

// TestRunOnce_ClusterScopedStrayNamespaceReachesApply proves
// checkApplyTarget does not reject metadata.namespace on cluster-scoped
// manifests; SSA still runs and the kube-apiserver accepts or rejects it.
func TestRunOnce_ClusterScopedStrayNamespaceReachesApply(t *testing.T) {
	ctx := context.Background()
	const name = "cr-stray-ns"
	dyn := newFakeDynamicClient(t, newClusterRoleObject(name))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity(rbacGroup, "clusterroles", "", name)
	content := newClusterRoleContentWithNamespace(t, name, "stray-namespace")
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Reason == desire.ReasonPreCheckFailed {
		t.Fatalf(
			"Reason = %q, want not %q: applier must not reject stray namespace on cluster-scoped kinds",
			c.Reason, desire.ReasonPreCheckFailed,
		)
	}
	switch c.Reason {
	case desire.ReasonApplied, desire.ReasonKubeAPIError:
		// Fake client may reject the stray namespace at apply time; envtest covers
		// real apiserver acceptance. Either outcome proves precheck did not block SSA.
	default:
		t.Fatalf(
			"condition = %+v, want Reason=%q or %q after forwarding to SSA",
			c, desire.ReasonApplied, desire.ReasonKubeAPIError,
		)
	}

	patch := findPatchAction(dyn.Actions(), clusterRoleGVR)
	if patch == nil {
		t.Fatalf("expected SSA apply to reach the dynamic client, actions=%v", dyn.Actions())
	}
	if patch.GetNamespace() != "" {
		t.Errorf("patch namespace = %q, want empty for a cluster-scoped resource", patch.GetNamespace())
	}
}

// TestRunOnce_ClusterScopedNonEmptyIdentityNamespaceGetsPreCheckFailed
// proves checkApplyTarget rejects a non-empty Identity.Namespace on a
// cluster-scoped kind. Namespace is part of the desire's target identity, so
// two desires that differ only in namespace would be distinct records both
// applying the same physical object and fighting under Force=true; the
// applier must never reach SSA in that case.
func TestRunOnce_ClusterScopedNonEmptyIdentityNamespaceGetsPreCheckFailed(t *testing.T) {
	ctx := context.Background()
	const name = "cr-bad-ns"
	dyn := newFakeDynamicClient(t, newClusterRoleObject(name))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity(rbacGroup, "clusterroles", "ns-a", name)
	seedApplyDesire(t, store, id, "owner-1", newClusterRoleContent(t, name))

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Status != metav1.ConditionFalse || c.Reason != desire.ReasonPreCheckFailed {
		t.Errorf("condition = %+v, want Successful=False/%q", c, desire.ReasonPreCheckFailed)
	}
	if !strings.Contains(c.Message, "must be empty for cluster-scoped resource") {
		t.Errorf("Message = %q, want it to mention the cluster-scoped namespace rule", c.Message)
	}
	if patch := findPatchAction(dyn.Actions(), clusterRoleGVR); patch != nil {
		t.Errorf("cluster-scoped desire with a namespace must not reach SSA, but got patch: %+v", patch)
	}
}

// TestRunOnce_StaleApplyWindowAfterStatusCASConflict covers the race where
// SSA succeeds against the list-time manifest but UpdateApplyDesireStatus loses
// a version conflict after the spec store has moved on: the cluster briefly
// holds the listed manifest until the next pass applies the updated spec.
func TestRunOnce_StaleApplyWindowAfterStatusCASConflict(t *testing.T) {
	ctx := context.Background()
	const name = "cm-stale-window"
	dyn := newFakeDynamicClient(t, newConfigMapObject(name, defaultNamespace))
	base := memory.New()

	listed := newConfigMapContent(t, name, defaultNamespace, map[string]string{"k": "listed"})
	updated := newConfigMapContent(t, name, defaultNamespace, map[string]string{"k": "updated"})

	status := &specBumpOnStatusConflictClient{
		Client:  desiretest.New(base, testManagementCluster),
		spec:    base,
		owner:   "owner-1",
		newSpec: desire.ApplySpec{KubeContent: updated},
	}
	r := New(status, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, name)
	seeded := seedApplyDesire(t, base, id, "owner-1", listed)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() [pass 1] error = %v, want nil", err)
	}

	obj, getErr := dyn.Resource(configMapGVR).Namespace(defaultNamespace).Get(ctx, name, metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("Get after pass 1: %v", getErr)
	}
	val, found, nestedErr := unstructured.NestedString(obj.Object, "data", "k")
	if nestedErr != nil || !found {
		t.Fatalf("expected ConfigMap data.k after pass 1, got found=%v err=%v", found, nestedErr)
	}
	if val != "listed" {
		t.Errorf("data.k after pass 1 = %q, want %q (cluster must reflect the list-time manifest)", val, "listed")
	}

	afterConflict, err := base.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire after pass 1: %v", err)
	}
	if afterConflict.Version <= seeded.Version {
		t.Errorf("Version = %d, want > %d after spec bump during status CAS conflict", afterConflict.Version, seeded.Version)
	}
	if afterConflict.Generation != seeded.Generation+1 {
		t.Errorf("Generation = %d, want %d after spec bump during status CAS conflict",
			afterConflict.Generation, seeded.Generation+1)
	}
	if string(afterConflict.Spec.KubeContent) != string(updated) {
		t.Errorf("spec after pass 1 = %q, want updated manifest %q", afterConflict.Spec.KubeContent, updated)
	}
	if len(afterConflict.Status.Conditions) != 0 {
		t.Errorf("Status = %+v, want unchanged (empty) after tolerated CAS conflict", afterConflict.Status.Conditions)
	}

	if rcErr := r.RunOnce(ctx); rcErr != nil {
		t.Fatalf("RunOnce() [pass 2] error = %v, want nil", rcErr)
	}

	obj2, getErr := dyn.Resource(configMapGVR).Namespace(defaultNamespace).Get(ctx, name, metav1.GetOptions{})
	if getErr != nil {
		t.Fatalf("Get after pass 2: %v", getErr)
	}
	val2, found2, nestedErr2 := unstructured.NestedString(obj2.Object, "data", "k")
	if nestedErr2 != nil || !found2 {
		t.Fatalf("expected ConfigMap data.k after pass 2, got found=%v err=%v", found2, nestedErr2)
	}
	if val2 != "updated" {
		t.Errorf("data.k after pass 2 = %q, want %q (next pass must apply the updated spec)", val2, "updated")
	}

	afterSecond, err := base.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire after pass 2: %v", err)
	}
	c := findCondition(afterSecond.Status, desire.TypeSuccessful)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != desire.ReasonApplied {
		t.Errorf("condition after pass 2 = %+v, want Successful=True Reason=%q", c, desire.ReasonApplied)
	} else if c.ObservedGeneration != afterSecond.Generation {
		t.Errorf("condition observed generation = %d, want %d", c.ObservedGeneration, afterSecond.Generation)
	}
}

func TestRunOnce_UnchangedDesireSuppressesStatusWrite(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-noop", defaultNamespace))
	base := memory.New()
	counting := &countingStatusClient{Client: desiretest.New(base, testManagementCluster)}
	r := New(counting, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-noop")
	content := newConfigMapContent(t, "cm-noop", defaultNamespace, map[string]string{"k": "v"})
	seedApplyDesire(t, base, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() [pass 1] error = %v, want nil", err)
	}
	callsAfterFirstPass := counting.updateCalls
	if callsAfterFirstPass == 0 {
		t.Fatalf("expected the first reconcile of a new desire to write status at least once")
	}
	afterFirst, err := base.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire after pass 1: %v", err)
	}

	if rcErr := r.RunOnce(ctx); rcErr != nil {
		t.Fatalf("RunOnce() [pass 2] error = %v, want nil", rcErr)
	}

	if counting.updateCalls != callsAfterFirstPass {
		t.Errorf(
			"UpdateApplyDesireStatus called %d times after pass 2, want still %d: "+
				"reconciling an unchanged desire must suppress the redundant status write",
			counting.updateCalls, callsAfterFirstPass,
		)
	}
	afterSecond, err := base.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire after pass 2: %v", err)
	}
	if afterSecond.Version != afterFirst.Version {
		t.Errorf(
			"Version changed from %d to %d across an unchanged reconcile pass, want no-op",
			afterFirst.Version, afterSecond.Version,
		)
	}
}

func TestRunOnce_GenerationTransitions(t *testing.T) {
	const targetName = "cm-generation-transition"
	for _, tc := range []struct {
		name, nextValue, firstReason, nextReason string
		firstStatus, nextStatus                  metav1.ConditionStatus
		firstValid, nextValid                    bool
	}{
		{
			name: "SameSuccessAtNewGeneration", firstValid: true, nextValid: true, nextValue: "v2",
			firstStatus: metav1.ConditionTrue, firstReason: desire.ReasonApplied,
			nextStatus: metav1.ConditionTrue, nextReason: desire.ReasonApplied,
		},
		{
			name: "SuccessToPreCheckFailure", firstValid: true, nextValid: false, nextValue: "v2",
			firstStatus: metav1.ConditionTrue, firstReason: desire.ReasonApplied,
			nextStatus: metav1.ConditionFalse, nextReason: desire.ReasonPreCheckFailed,
		},
		{
			name: "PreCheckFailureToSuccess", firstValid: false, nextValid: true, nextValue: "v2",
			firstStatus: metav1.ConditionFalse, firstReason: desire.ReasonPreCheckFailed,
			nextStatus: metav1.ConditionTrue, nextReason: desire.ReasonApplied,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dyn := newFakeDynamicClient(t, newConfigMapObject(targetName, defaultNamespace))
			store := memory.New()
			counting := &countingStatusClient{Client: desiretest.New(store, testManagementCluster)}
			r := New(counting, dyn, newTestMapper(), testManagementCluster)
			id := applyIdentity("", "configmaps", defaultNamespace, targetName)
			manifestName := func(valid bool) string {
				if valid {
					return targetName
				}
				return "wrong-name"
			}
			firstContent := newConfigMapContent(t, manifestName(tc.firstValid), defaultNamespace,
				map[string]string{"k": "v1"})
			seedApplyDesire(t, store, id, "owner-1", firstContent)

			if err := r.RunOnce(ctx); err != nil {
				t.Fatalf("RunOnce() [pass 1]: %v", err)
			}
			first, err := store.GetApplyDesire(ctx, id)
			if err != nil {
				t.Fatalf("GetApplyDesire after pass 1: %v", err)
			}
			requireApplyCondition(t, first, tc.firstStatus, tc.firstReason, first.Generation)
			if counting.updateCalls != 1 {
				t.Fatalf("status writes after pass 1 = %d, want 1", counting.updateCalls)
			}

			nextContent := newConfigMapContent(t, manifestName(tc.nextValid), defaultNamespace,
				map[string]string{"k": tc.nextValue})
			updated, err := store.UpdateApplyDesireSpec(
				ctx, id, desire.ApplySpec{KubeContent: nextContent}, "owner-1", first.Version,
			)
			if err != nil {
				t.Fatalf("UpdateApplyDesireSpec: %v", err)
			}
			if updated.Generation != first.Generation+1 {
				t.Fatalf("Generation after spec update = %d, want %d", updated.Generation, first.Generation+1)
			}
			requireApplyCondition(t, updated, tc.firstStatus, tc.firstReason, first.Generation)
			if !reflect.DeepEqual(updated.Status, first.Status) {
				t.Fatalf("status after spec update = %+v, want preserved status %+v", updated.Status, first.Status)
			}

			if err = r.RunOnce(ctx); err != nil {
				t.Fatalf("RunOnce() [pass 2]: %v", err)
			}
			second, err := store.GetApplyDesire(ctx, id)
			if err != nil {
				t.Fatalf("GetApplyDesire after pass 2: %v", err)
			}
			if second.Generation != updated.Generation {
				t.Fatalf("Generation after reconcile = %d, want %d", second.Generation, updated.Generation)
			}
			requireApplyCondition(t, second, tc.nextStatus, tc.nextReason, second.Generation)
			if counting.updateCalls != 2 {
				t.Fatalf("status writes after new generation = %d, want 2", counting.updateCalls)
			}
			if err = r.RunOnce(ctx); err != nil {
				t.Fatalf("RunOnce() [pass 3]: %v", err)
			}
			if counting.updateCalls != 2 {
				t.Errorf("status writes after steady-state pass = %d, want 2", counting.updateCalls)
			}
		})
	}
}

func TestRunOnce_IdenticalSpecUpdateKeepsConditionCurrent(t *testing.T) {
	ctx := context.Background()
	const targetName = "cm-identical-spec"
	dyn := newFakeDynamicClient(t, newConfigMapObject(targetName, defaultNamespace))
	store := memory.New()
	counting := &countingStatusClient{Client: desiretest.New(store, testManagementCluster)}
	r := New(counting, dyn, newTestMapper(), testManagementCluster)
	id := applyIdentity("", "configmaps", defaultNamespace, targetName)
	content := newConfigMapContent(t, targetName, defaultNamespace, map[string]string{"k": "v1"})
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() [pass 1]: %v", err)
	}
	first, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire after first pass: %v", err)
	}
	requireApplyCondition(t, first, metav1.ConditionTrue, desire.ReasonApplied, first.Generation)
	if counting.updateCalls != 1 {
		t.Fatalf("status writes after first pass = %d, want 1", counting.updateCalls)
	}

	updated, err := store.UpdateApplyDesireSpec(
		ctx, id, desire.ApplySpec{KubeContent: content}, "owner-1", first.Version,
	)
	if err != nil {
		t.Fatalf("UpdateApplyDesireSpec with identical content: %v", err)
	}
	if updated.Generation != first.Generation || updated.Version != first.Version+1 ||
		!reflect.DeepEqual(updated.Status, first.Status) {
		t.Fatalf("identical update = %+v, want unchanged generation/status and advanced Version from %+v", updated, first)
	}

	if err = r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() [pass 2]: %v", err)
	}
	second, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire after second pass: %v", err)
	}
	requireApplyCondition(t, second, metav1.ConditionTrue, desire.ReasonApplied, first.Generation)
	if counting.updateCalls != 1 || second.Version != updated.Version {
		t.Errorf("identical resubmission caused redundant status write: writes=%d Version=%d, want writes=1 Version=%d",
			counting.updateCalls, second.Version, updated.Version)
	}
}

func TestRunOnce_ReturnsErrorOnListFailure(t *testing.T) {
	ctx := context.Background()
	base := memory.New()
	listErr := errors.New("store unavailable")
	spec := desiretest.New(base, testManagementCluster)
	spec.ListErr = listErr
	dyn := newFakeDynamicClient(t)

	r := New(spec, dyn, newTestMapper(), testManagementCluster)

	if err := r.RunOnce(ctx); err == nil {
		t.Fatalf("RunOnce() error = nil, want non-nil when SpecStore.ListApplyDesires fails")
	}
}

// TestRunOnce_UnrecoverableRESTMappingFailureGetsPreCheckFailed proves a
// mapping error becomes PreCheckFailed without SSA.
func TestRunOnce_UnrecoverableRESTMappingFailureGetsPreCheckFailed(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t)
	mapper := newUnrecoverableMappingMapper()
	store := memory.New()
	r := New(desiretest.New(store, testManagementCluster), dyn, mapper, testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-no-mapping")
	content := newConfigMapContent(t, "cm-no-mapping", defaultNamespace, map[string]string{"k": "v"})
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil {
		t.Fatalf("status has no %q condition: %+v", desire.TypeSuccessful, got.Status)
	}
	if c.Status != metav1.ConditionFalse || c.Reason != desire.ReasonPreCheckFailed {
		t.Errorf("condition = %+v, want Status=False Reason=%q", c, desire.ReasonPreCheckFailed)
	}
	if !strings.Contains(c.Message, "no resource mapping") {
		t.Errorf("Message = %q, want it to mention the mapping failure", c.Message)
	}
	if patch := findPatchAction(dyn.Actions(), configMapGVR); patch != nil {
		t.Errorf("unrecoverable mapping failure should never reach the dynamic client, but got patch action: %+v", patch)
	}
}

// TestRunOnce_ManifestMissingNamespaceFallsBackToIdentityNamespace
// proves that an omitted metadata.namespace is not an identity mismatch:
// apply uses d.Identity.Namespace. Every other namespaced fixture sets
// metadata.namespace explicitly, leaving this branch unexercised.
func TestRunOnce_ManifestMissingNamespaceFallsBackToIdentityNamespace(t *testing.T) {
	ctx := context.Background()
	dyn := newFakeDynamicClient(t, newConfigMapObject("cm-no-ns-in-manifest", defaultNamespace))
	store := memory.New()
	dc := desiretest.New(store, testManagementCluster)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-no-ns-in-manifest")
	content := newConfigMapContentNoNamespace(t, "cm-no-ns-in-manifest", map[string]string{"k": "v"})
	seedApplyDesire(t, store, id, "owner-1", content)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce() error = %v, want nil", err)
	}

	patch := findPatchAction(dyn.Actions(), configMapGVR)
	if patch == nil {
		t.Fatalf("no SSA apply patch action recorded; actions=%v", dyn.Actions())
	}
	if patch.GetNamespace() != defaultNamespace {
		t.Errorf(
			"patch namespace = %q, want %q (fallback to Identity.Namespace when the manifest omits it)",
			patch.GetNamespace(), defaultNamespace,
		)
	}

	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	c := findCondition(got.Status, desire.TypeSuccessful)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != desire.ReasonApplied {
		t.Errorf("condition = %+v, want Status=True Reason=%q", c, desire.ReasonApplied)
	}
}

// TestRunOnce_SkipsApplyWhenDesireGoneBeforeApply proves applyToCluster's
// GetApplyDesire re-check prevents applying a desire that has already been
// removed from the SpecStore (e.g. superseded by a DeleteDesire) by the time
// the re-check runs, even though it was still present when ListApplyDesires
// listed it for this pass: no SSA patch is issued and no status is written.
func TestRunOnce_SkipsApplyWhenDesireGoneBeforeApply(t *testing.T) {
	ctx := t.Context()
	dyn := newFakeDynamicClient(t) // no live object
	store := memory.New()

	id := applyIdentity("", "configmaps", defaultNamespace, "cm-gone")
	seedApplyDesire(t, store, id, "owner-1",
		newConfigMapContent(t, "cm-gone", defaultNamespace, map[string]string{"k": "v"}))

	dc := desiretest.New(store, testManagementCluster)
	dc.Hide(id, desire.ErrNotFound)
	r := New(dc, dyn, newTestMapper(), testManagementCluster)

	if err := r.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	// No SSA patch may be issued for a desire gone from the store.
	if n := countApplyPatchActions(dyn.Actions(), configMapGVR); n != 0 {
		t.Errorf("apply patch actions = %d, want 0: a desire gone before apply must not be applied", n)
	}

	// And no status may be written for the skipped desire.
	got, err := store.GetApplyDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetApplyDesire: %v", err)
	}
	if len(got.Status.Conditions) != 0 {
		t.Errorf("status conditions = %d, want 0: a skipped desire must not get status", len(got.Status.Conditions))
	}
}

// Ensures the fake dynamic client satisfies dynamic.Interface required by New.
var _ dynamic.Interface = &dynamicfake.FakeDynamicClient{}
