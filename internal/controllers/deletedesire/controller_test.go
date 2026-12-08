package deletedesire

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/desiretest"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/memory"
)

const (
	rbacGroup      = "rbac.authorization.k8s.io"
	configMapsType = "configmaps"
)

// completedDeleteClient makes every GetDeleteDesire of doneID report the
// desire as already Deleted, simulating a concurrent update completing the
// deletion after the desire was listed but before this pass reaches it.
type completedDeleteClient struct {
	*desiretest.Client
	doneID desire.Identity
}

func (s *completedDeleteClient) GetDeleteDesire(
	ctx context.Context, id desire.Identity,
) (desire.DeleteDesire, error) {
	dd, err := s.Client.GetDeleteDesire(ctx, id)
	if err != nil {
		return dd, err
	}
	if id == s.doneID {
		dd.Status = deleted(desire.Status{}, dd.Generation) // IsDeleted(dd.Status) == true
	}
	return dd, nil
}

// partialDeleteList serves one reference and then fails the list, like a
// lister that collected some items before discovering that the final page
// failed (PAG-2).
type partialDeleteList struct {
	err     error
	partial desire.Identity
}

func (s partialDeleteList) ListReferences(
	ctx context.Context, kind desire.DesireType,
) ([]client.Reference, error) {
	return []client.Reference{{Identity: s.partial, Version: 1}}, s.err
}

func (partialDeleteList) GetDeleteDesire(
	context.Context, desire.Identity,
) (desire.DeleteDesire, error) {
	return desire.DeleteDesire{}, desire.ErrNotFound
}

func (partialDeleteList) WriteDeleteStatus(
	context.Context, desire.Identity, desire.Status, int64,
) error {
	return nil
}

func TestIncompleteListCannotDeleteLocalObject(t *testing.T) {
	store := memory.New()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "keep", Namespace: metav1.NamespaceDefault}}
	dyn := newFakeDynamicClient(t, cm)
	id := desire.Identity{ManagementCluster: "cluster-a", Type: desire.TypeDelete,
		Resource: configMapsType, Namespace: cm.Namespace, Name: cm.Name}
	record, err := store.CreateDeleteDesire(t.Context(), desire.DeleteDesire{Identity: id, Owner: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("final page unavailable")
	r := New(partialDeleteList{partial: record.Identity, err: failure},
		dyn, newTestMapper(), id.ManagementCluster)
	if err := r.RunOnce(t.Context()); !errors.Is(err, failure) {
		t.Fatalf("expected list failure, got %v", err)
	}
	if len(dyn.Actions()) != 0 {
		t.Fatalf("incomplete list triggered Kubernetes actions %v", dyn.Actions())
	}
	got, getErr := store.GetDeleteDesire(t.Context(), id)
	if getErr != nil {
		t.Fatalf("GetDeleteDesire: %v", getErr)
	}
	if len(got.Status.Conditions) != 0 {
		t.Fatalf("incomplete list wrote status %+v", got.Status.Conditions)
	}
}

// countingStatusClient counts status writes.
type countingStatusClient struct {
	*desiretest.Client
	updateCalls int
}

func (c *countingStatusClient) WriteDeleteStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	c.updateCalls++
	return c.Client.WriteDeleteStatus(ctx, id, status, version)
}

// Testing error mapping scenarios

// noMatchMapper always returns NoMatchError - simulates CRD uninstalled.
type noMatchMapper struct {
	meta.RESTMapper
}

func (m *noMatchMapper) KindFor(resource schema.GroupVersionResource) (schema.GroupVersionKind, error) {
	return schema.GroupVersionKind{}, &meta.NoResourceMatchError{PartialResource: resource}
}

func (m *noMatchMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	return nil, &meta.NoKindMatchError{GroupKind: gk}
}

func (m *noMatchMapper) Reset() {
	// No-op for test
}

// errorMapper returns a generic error (not NoMatchError) from KindFor.
type errorMapper struct {
	meta.RESTMapper
}

func (m *errorMapper) KindFor(resource schema.GroupVersionResource) (schema.GroupVersionKind, error) {
	return schema.GroupVersionKind{}, fmt.Errorf("simulated mapper error")
}

func (m *errorMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	return nil, fmt.Errorf("simulated mapper error")
}

func (m *errorMapper) Reset() {
	// No-op for test
}

// Fake test dynamic client
func newFakeDynamicClient(t *testing.T, objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("register corev1: %v", err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatalf("register rbacv1: %v", err)
	}
	return dynamicfake.NewSimpleDynamicClient(scheme, objs...)
}

// Fake test mapper
func newTestMapper() meta.RESTMapper {
	dm := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		{Group: "", Version: "v1"},
		{Group: rbacGroup, Version: "v1"},
	})
	dm.AddSpecific(
		schema.GroupVersionKind{Group: "", Version: "v1", Kind: "ConfigMap"},
		schema.GroupVersionResource{Group: "", Version: "v1", Resource: configMapsType},
		schema.GroupVersionResource{Group: "", Version: "v1", Resource: "configmap"},
		meta.RESTScopeNamespace,
	)
	dm.AddSpecific(
		schema.GroupVersionKind{Group: rbacGroup, Version: "v1", Kind: "ClusterRole"},
		schema.GroupVersionResource{Group: rbacGroup, Version: "v1", Resource: "clusterroles"},
		schema.GroupVersionResource{Group: rbacGroup, Version: "v1", Resource: "clusterrole"},
		meta.RESTScopeRoot,
	)
	return dm
}

// TestDeleteRunOnce tests the DeleteReconciler's RunOnce method across
// success and failure scenarios: successful deletion of namespaced and cluster-scoped
// resources, idempotent behavior when resources are already deleted, pre-check validation
// failures (invalid namespace, mapper errors), and special handling when resource types
// no longer exist (CRD uninstalled).
func TestDeleteRunOnce(t *testing.T) {
	testManagementCluster := "test-cluster"
	testStore := memory.New()
	testMapper := newTestMapper()
	testOwner := "test-owner"
	testNamespace := "default"
	t.Run("DeletesNamespacedResourceSuccessfully", func(t *testing.T) {

		testCtx := t.Context()
		testDynamicClient := newFakeDynamicClient(t,
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cm", Namespace: "default"},
			},
		)

		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, testMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "",
				Resource:          configMapsType,
				Namespace:         testNamespace,
				Name:              "test-cm",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type is not Successful, should be Successful")
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionTrue {
			t.Errorf("Condition 0: Status is not True, should be True")
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonDeleted {
			t.Errorf("Condition 0: Reason is not Deleted, should be Deleted")
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("DeletesClusterScopedResourceSuccessfully", func(t *testing.T) {

		testCtx := t.Context()

		testDynamicClient := newFakeDynamicClient(t,
			&rbacv1.ClusterRole{
				ObjectMeta: metav1.ObjectMeta{Name: "test-clusterrole"},
			},
		)
		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, testMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             rbacGroup,
				Resource:          "clusterroles",
				Namespace:         "",
				Name:              "test-clusterrole",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type is not Successful, should be Successful")
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionTrue {
			t.Errorf("Condition 0: Status is not True, should be True")
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonDeleted {
			t.Errorf("Condition 0: Reason is not Deleted, should be Deleted")
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("SkipsAllApiserverCallsWhenDesireAlreadyRecordedDeleted", func(t *testing.T) {
		testCtx := t.Context()

		// A live resource still exists on the cluster...
		testDynamicClient := newFakeDynamicClient(t,
			&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm-done", Namespace: testNamespace}},
		)

		// ...but the re-check reports the desire already completed Deleted, so
		// the guard must short-circuit before touching the apiserver at all -
		// not even the GET. Fail on any action.
		var apiCalled bool
		testDynamicClient.PrependReactor("*", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			apiCalled = true
			return false, nil, nil // fall through to the default reactor
		})

		baseStore := memory.New()
		id := desire.Identity{
			Type:              desire.TypeDelete,
			ManagementCluster: testManagementCluster,
			Group:             "",
			Resource:          configMapsType,
			Namespace:         testNamespace,
			Name:              "cm-done",
		}
		if _, err := baseStore.CreateDeleteDesire(testCtx, desire.DeleteDesire{
			Identity: id, Owner: testOwner, Version: 1,
		}); err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		dr := New(
			&completedDeleteClient{Client: desiretest.New(baseStore, testManagementCluster), doneID: id},
			testDynamicClient, testMapper, testManagementCluster,
		)

		if err := dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		if apiCalled {
			t.Error("made an apiserver call for a desire already recorded Deleted; the re-check must skip it entirely")
		}
	})

	t.Run("RefreshesStaleObservedGenerationOnAlreadyDeletedDesire", func(t *testing.T) {
		testCtx := t.Context()

		testDynamicClient := newFakeDynamicClient(t,
			&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm-legacy-deleted", Namespace: testNamespace}},
		)
		var apiCalled bool
		testDynamicClient.PrependReactor("*", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			apiCalled = true
			return false, nil, nil // fall through to the default reactor
		})

		base := memory.New()
		id := desire.Identity{
			Type:              desire.TypeDelete,
			ManagementCluster: testManagementCluster,
			Group:             "",
			Resource:          configMapsType,
			Namespace:         testNamespace,
			Name:              "cm-legacy-deleted",
		}
		created, err := base.CreateDeleteDesire(testCtx, desire.DeleteDesire{
			Identity: id, Owner: testOwner, Version: 1,
		})
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		// Legacy record: Deleted but ObservedGeneration never stamped.
		legacyStatus := desire.Status{Conditions: []metav1.Condition{{
			Type:               desire.TypeSuccessful,
			Status:             metav1.ConditionTrue,
			Reason:             desire.ReasonDeleted,
			LastTransitionTime: metav1.Now(),
		}}}
		if _, err = base.UpdateDeleteDesireStatus(testCtx, id, legacyStatus, created.Version); err != nil {
			t.Fatalf("seed legacy status: UpdateDeleteDesireStatus() error = %v", err)
		}

		dr := New(desiretest.New(base, testManagementCluster), testDynamicClient, testMapper, testManagementCluster)

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		if apiCalled {
			t.Error("made an apiserver call for a desire already recorded Deleted; " +
				"refreshing ObservedGeneration must not touch the cluster")
		}

		updatedDesire, err := base.GetDeleteDesire(testCtx, id)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}
		if len(updatedDesire.Status.Conditions) != 1 {
			t.Fatalf("Conditions = %d, want 1: %+v", len(updatedDesire.Status.Conditions), updatedDesire.Status.Conditions)
		}
		cond := updatedDesire.Status.Conditions[0]
		if cond.Status != metav1.ConditionTrue || cond.Reason != desire.ReasonDeleted {
			t.Fatalf("condition = %+v, want Status=True Reason=Deleted", cond)
		}
		if cond.ObservedGeneration != updatedDesire.Generation {
			t.Errorf("ObservedGeneration = %d, want %d (refreshed from the stale zero value)",
				cond.ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("SucceedsWithoutDeleteCallWhenResourceAlreadyGone", func(t *testing.T) {
		testCtx := t.Context()

		// Don't seed any resources - the target is already gone from the
		// cluster, so executeDelete's first GET returns NotFound.
		testDynamicClient := newFakeDynamicClient(t)

		// Fail loudly if a DELETE is ever issued: a resource confirmed absent
		// on the first GET must short-circuit to ReasonDeleted without one.
		var deleteIssued bool
		testDynamicClient.PrependReactor("delete", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			deleteIssued = true
			return false, nil, nil // fall through to the default reactor
		})

		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, testMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "",
				Resource:          configMapsType,
				Namespace:         testNamespace,
				Name:              "nonexistent-cm",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		if deleteIssued {
			t.Error("DELETE was issued for an already-absent resource; first GET must short-circuit to Deleted")
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type = %s, want Successful", updatedDesire.Status.Conditions[0].Type)
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionTrue {
			t.Errorf("Condition 0: Status = %s, want True", updatedDesire.Status.Conditions[0].Status)
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonDeleted {
			t.Errorf("Condition 0: Reason = %s, want Deleted", updatedDesire.Status.Conditions[0].Reason)
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("PreCheckFailsWhenNamespacedResourceHasEmptyNamespace", func(t *testing.T) {
		testCtx := t.Context()

		testDynamicClient := newFakeDynamicClient(t)
		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, testMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "",
				Resource:          configMapsType,
				Namespace:         "", // Invalid: ConfigMap is namespaced!
				Name:              "test-cm-invalid",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type = %s, want Successful", updatedDesire.Status.Conditions[0].Type)
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionFalse {
			t.Errorf("Condition 0: Status = %s, want False", updatedDesire.Status.Conditions[0].Status)
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonPreCheckFailed {
			t.Errorf("Condition 0: Reason = %s, want PreCheckFailed", updatedDesire.Status.Conditions[0].Reason)
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("PreCheckFailsWhenResourceTypeDoesNotExist", func(t *testing.T) {
		testCtx := t.Context()

		testDynamicClient := newFakeDynamicClient(t)
		// Use a mapper that always returns NoMatchError (CRD uninstalled)
		noMatchMapper := &noMatchMapper{}
		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, noMatchMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "example.com",
				Resource:          "customresources",
				Namespace:         testNamespace,
				Name:              "my-custom-resource",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type = %s, want Successful", updatedDesire.Status.Conditions[0].Type)
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionFalse {
			t.Errorf("Condition 0: Status = %s, want False", updatedDesire.Status.Conditions[0].Status)
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonPreCheckFailed {
			t.Errorf("Condition 0: Reason = %s, want PreCheckFailed", updatedDesire.Status.Conditions[0].Reason)
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("PreCheckFailsWhenMapperReturnsGenericError", func(t *testing.T) {
		testCtx := t.Context()

		testDynamicClient := newFakeDynamicClient(t)
		// Use a mapper that returns a generic error (not NoMatchError)
		errMapper := &errorMapper{}
		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, errMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "",
				Resource:          configMapsType,
				Namespace:         testNamespace,
				Name:              "test-cm-negative",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type = %s, want Successful", updatedDesire.Status.Conditions[0].Type)
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionFalse {
			t.Errorf("Condition 0: Status = %s, want False", updatedDesire.Status.Conditions[0].Status)
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonPreCheckFailed {
			t.Errorf("Condition 0: Reason = %s, want PreCheckFailed", updatedDesire.Status.Conditions[0].Reason)
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("RecordsKubeAPIErrorWhenGetFails", func(t *testing.T) {
		testCtx := t.Context()

		testDynamicClient := newFakeDynamicClient(t,
			&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cm-get-fails", Namespace: testNamespace}},
		)
		getErr := fmt.Errorf("simulated apiserver outage")
		testDynamicClient.PrependReactor("get", configMapsType, func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, getErr
		})

		dr := New(desiretest.New(testStore, testManagementCluster), testDynamicClient, testMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "",
				Resource:          configMapsType,
				Namespace:         testNamespace,
				Name:              "cm-get-fails",
			},
			Owner:   testOwner,
			Version: 1,
		}
		testDesire, err := testStore.CreateDeleteDesire(testCtx, testDesire)
		if err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err = dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() error = %v, should be nil", err)
		}

		updatedDesire, err := testStore.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}

		if len(updatedDesire.Status.Conditions) == 0 {
			t.Fatalf("Status.Conditions is empty, should be updated")
		}
		if updatedDesire.Status.Conditions[0].Type != desire.TypeSuccessful {
			t.Errorf("Condition 0: Type = %s, want Successful", updatedDesire.Status.Conditions[0].Type)
		}
		if updatedDesire.Status.Conditions[0].Status != metav1.ConditionFalse {
			t.Errorf("Condition 0: Status = %s, want False", updatedDesire.Status.Conditions[0].Status)
		}
		if updatedDesire.Status.Conditions[0].Reason != desire.ReasonKubeAPIError {
			t.Errorf("Condition 0: Reason = %s, want KubeAPIError", updatedDesire.Status.Conditions[0].Reason)
		}
		if updatedDesire.Status.Conditions[0].ObservedGeneration != updatedDesire.Generation {
			t.Errorf("Condition 0: ObservedGeneration = %d, want %d",
				updatedDesire.Status.Conditions[0].ObservedGeneration, updatedDesire.Generation)
		}
	})

	t.Run("SuppressesRedundantStatusWriteWhenUnchanged", func(t *testing.T) {
		testCtx := t.Context()

		deletionTimestamp := metav1.NewTime(metav1.Now().Truncate(time.Second))
		testDynamicClient := newFakeDynamicClient(t,
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "cm-stuck",
					Namespace:         testNamespace,
					UID:               "fixed-uid",
					DeletionTimestamp: &deletionTimestamp,
					Finalizers:        []string{"example.com/finalizer"},
				},
			},
		)
		base := memory.New()
		counting := &countingStatusClient{Client: desiretest.New(base, testManagementCluster)}
		dr := New(counting, testDynamicClient, testMapper, testManagementCluster)

		testDesire := desire.DeleteDesire{
			Identity: desire.Identity{
				Type:              desire.TypeDelete,
				ManagementCluster: testManagementCluster,
				Group:             "",
				Resource:          configMapsType,
				Namespace:         testNamespace,
				Name:              "cm-stuck",
			},
			Owner:   testOwner,
			Version: 1,
		}
		if _, err := base.CreateDeleteDesire(testCtx, testDesire); err != nil {
			t.Fatalf("CreateDeleteDesire() error = %v", err)
		}

		if err := dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() [1st] error = %v, should be nil", err)
		}
		if counting.updateCalls != 1 {
			t.Fatalf("status update calls after 1st pass = %d, want 1", counting.updateCalls)
		}
		afterFirst, err := base.GetDeleteDesire(testCtx, testDesire.Identity)
		if err != nil {
			t.Fatalf("GetDeleteDesire() error = %v", err)
		}
		if len(afterFirst.Status.Conditions) != 1 {
			t.Fatalf("test setup: Conditions = %d, want exactly 1: %+v",
				len(afterFirst.Status.Conditions), afterFirst.Status.Conditions)
		}
		cond := afterFirst.Status.Conditions[0]
		if cond.Status != metav1.ConditionFalse || cond.Reason != desire.ReasonWaitingForDeletion {
			t.Fatalf("test setup: Condition 0 = %+v, want Status=False Reason=WaitingForDeletion", cond)
		}
		if cond.ObservedGeneration != afterFirst.Generation {
			t.Fatalf("test setup: Condition 0 ObservedGeneration = %d, want %d",
				cond.ObservedGeneration, afterFirst.Generation)
		}

		if err := dr.RunOnce(testCtx); err != nil {
			t.Fatalf("RunOnce() [2nd] error = %v, should be nil", err)
		}
		if counting.updateCalls != 1 {
			t.Errorf("status update calls after 2nd pass = %d, want still 1: "+
				"unchanged status/ObservedGeneration must suppress the redundant write", counting.updateCalls)
		}
	})
}
