package readdesire

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/cache"

	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/desiretest"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/memory"
	"github.com/stretchr/testify/require"
)

// ---- fixtures & helpers -------------------------------------------------

const testDataKey = "key"

// fakeInformer is a minimal cache.SharedIndexInformer stub that returns a
// fixed HasSynced value, used to control the synced state reported by
// InformerManager.Lister without starting a real informer.
type fakeInformer struct {
	cache.SharedIndexInformer
	synced bool
}

func (f fakeInformer) HasSynced() bool { return f.synced }

// seedInformer injects a fake tracked informer entry for key into c's
// InformerManager, wired to lister with the given synced state - bypassing
// real informer startup so sync/observe can be tested in isolation.
func seedInformer(c *Controller, key desire.Identity, lister cache.GenericLister, synced bool) {
	c.informers.informers[key] = &trackedInformer{lister: lister, informer: fakeInformer{synced: synced}}
}

// ---- decorators used to observe/inject store behavior -------------------

// countingStatusClient counts Read status writes, to prove the no-op path
// never reaches the store.
type countingStatusClient struct {
	*desiretest.Client
	updateCalls int
}

func (c *countingStatusClient) WriteReadStatus(
	ctx context.Context, id desire.Identity, status desire.ReadStatus,
) error {
	c.updateCalls++
	return c.Client.WriteReadStatus(ctx, id, status)
}

func assertStatusWriteCounts(
	t *testing.T, store *countingStatusClient, controller *Controller,
	wantUpdates int, wantPerformed, wantSkipped, wantFailed uint64,
) {
	t.Helper()
	if store.updateCalls != wantUpdates {
		t.Errorf("status update calls = %d, want %d", store.updateCalls, wantUpdates)
	}
	if got := controller.PerformedStatusWrites(); got != wantPerformed {
		t.Errorf("performed status writes = %d, want %d", got, wantPerformed)
	}
	if got := controller.SkippedStatusWrites(); got != wantSkipped {
		t.Errorf("skipped status writes = %d, want %d", got, wantSkipped)
	}
	if got := controller.FailedStatusWrites(); got != wantFailed {
		t.Errorf("failed status writes = %d, want %d", got, wantFailed)
	}
}

// erroringStatusClient fails every Read status write with err.
type erroringStatusClient struct {
	*desiretest.Client
	err error
}

func (e *erroringStatusClient) WriteReadStatus(
	context.Context, desire.Identity, desire.ReadStatus,
) error {
	return e.err
}

// flakyStatusClient fails the first write and delegates subsequent writes to
// the underlying store, modeling a transient backend failure.
type flakyStatusClient struct {
	*desiretest.Client
	remainingFailures int
}

func (f *flakyStatusClient) WriteReadStatus(
	ctx context.Context, id desire.Identity, status desire.ReadStatus,
) error {
	if f.remainingFailures > 0 {
		f.remainingFailures--
		return errTransientUpdate
	}
	return f.Client.WriteReadStatus(ctx, id, status)
}

var errTransientUpdate = errors.New("temporary status store outage")

// getErroringStatusClient fails every GetReadDesire call with err - used to
// drive sync() into returning a specific error (including context.Canceled/
// DeadlineExceeded, which never occurs naturally against memory.Store) so
// processNextWorkItem's Forget-vs-AddRateLimited dispatch can be tested
// deterministically without needing a real canceled context.
type getErroringStatusClient struct {
	*desiretest.Client
	err error
}

func (g *getErroringStatusClient) GetReadDesire(context.Context, desire.Identity) (desire.ReadDesire, error) {
	return desire.ReadDesire{}, g.err
}

// ---- tests ---------------------------------------------------------------

// TestSync_FoundObjectRecordsSynced proves a found object in a synced cache
// records ReasonSynced with the object's content.
func TestSync_FoundObjectRecordsSynced(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	id := readIdentity("default", "cm-found")
	seedReadDesire(t, store, id, "owner-1")

	obj := newUnstructuredConfigMap("cm-found", "default", map[string]any{testDataKey: "v"})
	c := New(desiretest.New(store, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR, obj), true)

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() error = %v, want nil", err)
	}

	got, err := store.GetReadDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetReadDesire: %v", err)
	}
	cond := findCondition(got.Status.Status, desire.TypeSuccessful)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != desire.ReasonSynced {
		t.Errorf("condition = %+v, want Status=True Reason=%q", cond, desire.ReasonSynced)
	}
	if cond != nil && cond.ObservedGeneration != got.Generation {
		t.Errorf("condition.ObservedGeneration = %d, want %d", cond.ObservedGeneration, got.Generation)
	}
	wantContent, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("marshal want content: %v", err)
	}
	if string(got.Status.KubeContent) != string(wantContent) {
		t.Errorf("KubeContent = %s, want %s", got.Status.KubeContent, wantContent)
	}
}

// TestSync_SyncedEmptyCacheRecordsNotFound proves that a synced cache with no
// object is a confirmed absence: the informer completed its initial list and
// the object is genuinely not there.
func TestSync_SyncedEmptyCacheRecordsNotFound(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	id := readIdentity("default", "cm-empty-cache")
	seedReadDesire(t, store, id, "owner-1")

	c := New(desiretest.New(store, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR), true)

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() error = %v, want nil", err)
	}

	got, err := store.GetReadDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetReadDesire: %v", err)
	}
	cond := findCondition(got.Status.Status, desire.TypeSuccessful)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != desire.ReasonNotFound {
		t.Errorf("condition = %+v, want Status=False Reason=%q", cond, desire.ReasonNotFound)
	}
	if cond != nil && cond.ObservedGeneration != got.Generation {
		t.Errorf("condition.ObservedGeneration = %d, want %d", cond.ObservedGeneration, got.Generation)
	}
}

// TestSync_UnsyncedEmptyCacheRecordsKubeAPIError proves that a NotFound from
// an unsynced cache is ambiguous (could be RBAC denial, network partition)
// and must not be reported as a confirmed absence.
func TestSync_UnsyncedEmptyCacheRecordsKubeAPIError(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	id := readIdentity("default", "cm-unsynced-cache")
	seedReadDesire(t, store, id, "owner-1")

	c := New(desiretest.New(store, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR), false)

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() error = %v, want nil", err)
	}

	got, err := store.GetReadDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetReadDesire: %v", err)
	}
	cond := findCondition(got.Status.Status, desire.TypeSuccessful)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != desire.ReasonKubeAPIError {
		t.Errorf("condition = %+v, want Status=False Reason=%q", cond, desire.ReasonKubeAPIError)
	}
	if cond != nil && cond.ObservedGeneration != got.Generation {
		t.Errorf("condition.ObservedGeneration = %d, want %d", cond.ObservedGeneration, got.Generation)
	}
}

// TestSync_NoTrackedInformerRecordsNotFound proves the "no informer at all"
// path (teardown race) records NotFound - distinct from the empty-cache path
// above, which goes through the lister.
func TestSync_NoTrackedInformerRecordsNotFound(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	id := readIdentity("default", "cm-no-informer")
	seedReadDesire(t, store, id, "owner-1")

	c := New(desiretest.New(store, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	// No seedInformer call: exercises the "no informer yet" path.

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() error = %v, want nil", err)
	}

	got, err := store.GetReadDesire(ctx, id)
	if err != nil {
		t.Fatalf("GetReadDesire: %v", err)
	}
	cond := findCondition(got.Status.Status, desire.TypeSuccessful)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != desire.ReasonNotFound {
		t.Errorf("condition = %+v, want Status=False Reason=%q", cond, desire.ReasonNotFound)
	}
}

func TestSync_DeletedDesireIsNoop(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	id := readIdentity("default", "cm-gone") // never seeded: GetReadDesire returns ErrNotFound

	c := New(desiretest.New(store, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() error = %v, want nil for a desire that no longer exists", err)
	}
}

func TestSync_UnchangedObjectSuppressesStatusWrite(t *testing.T) {
	ctx := context.Background()
	base := memory.New()
	counting := &countingStatusClient{Client: desiretest.New(base, testManagementCluster)}
	id := readIdentity("default", "cm-noop")
	seedReadDesire(t, base, id, "owner-1")

	obj := newUnstructuredConfigMap("cm-noop", "default", map[string]any{testDataKey: "v"})
	c := New(counting, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR, obj), true)

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() [1st] error = %v, want nil", err)
	}
	assertStatusWriteCounts(t, counting, c, 1, 1, 0, 0)

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() [2nd] error = %v, want nil", err)
	}
	assertStatusWriteCounts(t, counting, c, 1, 1, 1, 0)
}

func TestSync_ServerMetadataChangeSuppressesStatusWrite(t *testing.T) {
	tests := []struct {
		field string
	}{
		{field: managedFieldsField},
		{field: resourceVersionField},
		{field: generationField},
	}

	for _, tt := range tests {
		t.Run(tt.field, func(t *testing.T) {
			ctx := context.Background()
			base := memory.New()
			id := readIdentity("default", "cm-server-metadata-"+strings.ToLower(tt.field))
			seedReadDesire(t, base, id, "owner-1")

			initial := newUnstructuredConfigMap(id.Name, id.Namespace, map[string]any{testDataKey: "value"})
			first := New(desiretest.New(base, testManagementCluster), newFakeDynamicClient(t),
				newTestMapper(), testManagementCluster, time.Hour)
			seedInformer(first, id, newLister(t, configMapGVR, initial), true)
			if err := first.sync(ctx, id); err != nil {
				t.Fatalf("sync() [initial] error = %v, want nil", err)
			}

			observed := newUnstructuredConfigMap(id.Name, id.Namespace, map[string]any{testDataKey: "value"})
			metadata, ok := observed.Object[metadataField].(map[string]any)
			if !ok {
				t.Fatalf("fixture metadata is not a map: %T", observed.Object[metadataField])
			}
			switch tt.field {
			case managedFieldsField:
				metadata[tt.field] = []any{map[string]any{"manager": "different-manager"}}
			case resourceVersionField:
				metadata[tt.field] = "2"
			case generationField:
				metadata[tt.field] = int64(2)
			default:
				t.Fatalf("unhandled test field %q", tt.field)
			}

			counting := &countingStatusClient{Client: desiretest.New(base, testManagementCluster)}
			second := New(counting, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
			seedInformer(second, id, newLister(t, configMapGVR, observed), true)
			if err := second.sync(ctx, id); err != nil {
				t.Fatalf("sync() [server metadata change] error = %v, want nil", err)
			}

			assertStatusWriteCounts(t, counting, second, 0, 0, 1, 0)
		})
	}
}

func TestSync_MeaningfulObjectChangeWritesStatus(t *testing.T) {
	ctx := context.Background()
	base := memory.New()
	id := readIdentity("default", "cm-changed")
	seedReadDesire(t, base, id, "owner-1")

	initial := newUnstructuredConfigMap(id.Name, id.Namespace, map[string]any{testDataKey: "one"})
	first := New(desiretest.New(base, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(first, id, newLister(t, configMapGVR, initial), true)
	if err := first.sync(ctx, id); err != nil {
		t.Fatalf("sync() [initial] error = %v, want nil", err)
	}

	changed := newUnstructuredConfigMap(id.Name, id.Namespace, map[string]any{testDataKey: "two"})
	counting := &countingStatusClient{Client: desiretest.New(base, testManagementCluster)}
	second := New(counting, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(second, id, newLister(t, configMapGVR, changed), true)
	if err := second.sync(ctx, id); err != nil {
		t.Fatalf("sync() [changed] error = %v, want nil", err)
	}

	assertStatusWriteCounts(t, counting, second, 1, 1, 0, 0)
}

// TestSync_UpdateFailureIsPropagatedForRetry proves that any
// UpdateReadDesireStatus failure is returned by sync (not swallowed), so
// processNextWorkItem's AddRateLimited retries it promptly. Read status
// writes do not check the ReadDesire Version (no CAS, never
// ErrVersionConflict - see statusStore), so this covers a generic backend
// failure rather than a version race specifically.
func TestSync_UpdateFailureIsPropagatedForRetry(t *testing.T) {
	ctx := context.Background()
	base := memory.New()
	id := readIdentity("default", "cm-update-fails")
	seedReadDesire(t, base, id, "owner-1")

	updateErr := errors.New("status store unavailable")
	failing := &erroringStatusClient{Client: desiretest.New(base, testManagementCluster), err: updateErr}
	obj := newUnstructuredConfigMap("cm-update-fails", "default", map[string]any{testDataKey: "v"})
	c := New(failing, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR, obj), true)

	err := c.sync(ctx, id)
	if !errors.Is(err, updateErr) {
		t.Fatalf("sync() error = %v, want it to wrap %v so the workqueue retries", err, updateErr)
	}
	if got := c.PerformedStatusWrites(); got != 0 {
		t.Errorf("performed status writes after failed update = %d, want 0", got)
	}
	if got := c.SkippedStatusWrites(); got != 0 {
		t.Errorf("skipped status writes after failed update = %d, want 0", got)
	}
	if got := c.FailedStatusWrites(); got != 1 {
		t.Errorf("failed status writes after failed update = %d, want 1", got)
	}
}

func TestSync_TransientUpdateFailureThenSuccessCountsBothOutcomes(t *testing.T) {
	ctx := context.Background()
	base := memory.New()
	id := readIdentity("default", "cm-transient-update")
	seedReadDesire(t, base, id, "owner-1")

	flaky := &flakyStatusClient{Client: desiretest.New(base, testManagementCluster), remainingFailures: 2}
	obj := newUnstructuredConfigMap("cm-transient-update", "default", map[string]any{testDataKey: "v"})
	c := New(flaky, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR, obj), true)

	if err := c.sync(ctx, id); !errors.Is(err, errTransientUpdate) {
		t.Fatalf("sync() [failed attempt] error = %v, want it to wrap %v", err, errTransientUpdate)
	}
	if got := c.FailedStatusWrites(); got != 1 {
		t.Fatalf("failed status writes after first attempt = %d, want 1", got)
	}

	if err := c.sync(ctx, id); !errors.Is(err, errTransientUpdate) {
		t.Fatalf("sync() [second failed attempt] error = %v, want it to wrap %v", err, errTransientUpdate)
	}
	if got := c.FailedStatusWrites(); got != 2 {
		t.Fatalf("failed status writes after second attempt = %d, want 2", got)
	}

	if err := c.sync(ctx, id); err != nil {
		t.Fatalf("sync() [retry] error = %v, want nil", err)
	}
	if got := c.FailedStatusWrites(); got != 2 {
		t.Errorf("failed status writes after successful retry = %d, want 2", got)
	}
	if got := c.PerformedStatusWrites(); got != 1 {
		t.Errorf("performed status writes after successful retry = %d, want 1", got)
	}
}

// staleDataValue marks a cached configmap fixture as the stale one being
// superseded by a live re-Get, across the observeLive fallback tests below.
const staleDataValue = "stale"

// TestSync_VersionMismatchFallback covers observeLive's outcomes when the
// informer cache's object disagrees with the declared TargetVersion "v1":
// recovering via a live Get that agrees, escalating when the live Get still
// disagrees or is genuinely gone, and escalating when the fallback GVR
// itself can't be resolved.
func TestSync_VersionMismatchFallback(t *testing.T) {
	const namespace = "default"
	cases := []struct {
		mapper          meta.ResettableRESTMapper
		name            string
		cmName          string
		liveAPIVersion  string
		wantStatus      metav1.ConditionStatus
		wantReason      string
		liveExists      bool
		wantLiveContent bool
	}{
		{
			name:            "RecoversViaLiveGet",
			cmName:          "cm-recovers-via-live-get",
			liveExists:      true,
			mapper:          newTestMapper(),
			wantStatus:      metav1.ConditionTrue,
			wantReason:      desire.ReasonSynced,
			wantLiveContent: true,
		},
		{
			name:           "EscalatesWhenLiveGetStillWrong",
			cmName:         "cm-escalates-when-live-get-still-wrong",
			liveExists:     true,
			liveAPIVersion: "v2",
			mapper:         newTestMapper(),
			wantStatus:     metav1.ConditionFalse,
			wantReason:     desire.ReasonKubeAPIError,
		},
		{
			name:       "LiveGetNotFoundRecordsNotFound",
			cmName:     "cm-live-get-not-found",
			mapper:     newTestMapper(),
			wantStatus: metav1.ConditionFalse,
			wantReason: desire.ReasonNotFound,
		},
		{
			name:       "EscalatesWhenGVRResolutionFails",
			cmName:     "cm-escalates-when-gvr-resolution-fails",
			mapper:     newNoMatchMapper(),
			wantStatus: metav1.ConditionFalse,
			wantReason: desire.ReasonKubeAPIError,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := memory.New()
			id := readIdentity(namespace, tc.cmName)
			seedReadDesire(t, store, id, "owner-1") // declares TargetVersion "v1"

			// The cache is always stale in this scenario: it reports apiVersion "v2".
			stale := newUnstructuredConfigMap(id.Name, namespace, map[string]any{"k": staleDataValue})
			stale.SetAPIVersion("v2")

			dyn := newFakeDynamicClient(t)
			var createdLive *unstructured.Unstructured
			if tc.liveExists {
				live := newUnstructuredConfigMap(id.Name, namespace, map[string]any{"k": "live"})
				if tc.liveAPIVersion != "" {
					live.SetAPIVersion(tc.liveAPIVersion)
				}
				created, err := dyn.Resource(configMapGVR).Namespace(namespace).Create(ctx, live, metav1.CreateOptions{})
				if err != nil {
					t.Fatalf("seed live object: %v", err)
				}
				createdLive = created
			}

			c := New(desiretest.New(store, testManagementCluster), dyn, tc.mapper, testManagementCluster, time.Hour)
			seedInformer(c, id, newLister(t, configMapGVR, stale), true)

			if err := c.sync(ctx, id); err != nil {
				t.Fatalf("sync() error = %v, want nil", err)
			}

			got, err := store.GetReadDesire(ctx, id)
			if err != nil {
				t.Fatalf("GetReadDesire: %v", err)
			}
			cond := findCondition(got.Status.Status, desire.TypeSuccessful)
			if cond == nil || cond.Status != tc.wantStatus || cond.Reason != tc.wantReason {
				t.Errorf("condition = %+v, want Status=%s Reason=%q", cond, tc.wantStatus, tc.wantReason)
			}

			if tc.wantLiveContent {
				wantContent, err := json.Marshal(createdLive)
				if err != nil {
					t.Fatalf("marshal want content: %v", err)
				}
				if string(got.Status.KubeContent) != string(wantContent) {
					t.Errorf("KubeContent = %s, want the live object's content %s, not the stale cached one",
						got.Status.KubeContent, wantContent)
				}
			}
		})
	}
}

// ---- processNextWorkItem retry dispatch ----------------------------------

// TestProcessNextWorkItem_SuccessForgetsKey proves a successful sync forgets
// the key, resetting any prior backoff, rather than leaving it rate-limited.
func TestProcessNextWorkItem_SuccessForgetsKey(t *testing.T) {
	ctx := context.Background()
	store := memory.New()
	id := readIdentity("default", "cm-success")
	seedReadDesire(t, store, id, "owner-1")
	obj := newUnstructuredConfigMap("cm-success", "default", map[string]any{testDataKey: "v"})

	c := New(desiretest.New(store, testManagementCluster), newFakeDynamicClient(t),
		newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR, obj), true)
	queue := c.queue
	defer queue.ShutDown()

	// Simulate a prior failed attempt so Forget's effect (resetting the
	// backoff counter) is actually observable, instead of trivially true.
	queue.AddRateLimited(id)
	if n := queue.NumRequeues(id); n != 1 {
		t.Fatalf("test setup: NumRequeues = %d, want 1", n)
	}

	if !c.processNextWorkItem(ctx) {
		t.Fatal("processNextWorkItem() = false, want true (queue not shut down)")
	}
	if n := queue.NumRequeues(id); n != 0 {
		t.Errorf("NumRequeues = %d, want 0: a successful sync must Forget the key, resetting backoff", n)
	}
}

// TestProcessNextWorkItem_ContextCanceledForgetsKey proves context
// cancellation is treated as caller-driven shutdown, not a resource
// failure: the key is forgotten, never retried with backoff.
func TestProcessNextWorkItem_ContextCanceledForgetsKey(t *testing.T) {
	ctx := context.Background()
	id := readIdentity("default", "cm-canceled")
	failing := &getErroringStatusClient{Client: desiretest.New(memory.New(), testManagementCluster), err: context.Canceled}

	c := New(failing, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	queue := c.queue
	defer queue.ShutDown()
	queue.Add(id)

	c.processNextWorkItem(ctx)

	if n := queue.NumRequeues(id); n != 0 {
		t.Errorf("NumRequeues = %d, want 0: context cancellation must not trigger a backoff retry", n)
	}
}

// TestProcessNextWorkItem_GenericErrorRetries proves a generic sync failure
// (backend unavailable, not context cancellation) is retried via
// AddRateLimited rather than being dropped.
func TestProcessNextWorkItem_GenericErrorRetries(t *testing.T) {
	ctx := context.Background()
	id := readIdentity("default", "cm-retry")
	failing := &getErroringStatusClient{
		Client: desiretest.New(memory.New(), testManagementCluster), err: errors.New("backend unavailable")}

	c := New(failing, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	queue := c.queue
	defer queue.ShutDown()
	queue.Add(id)

	c.processNextWorkItem(ctx)

	if n := queue.NumRequeues(id); n != 1 {
		t.Errorf("NumRequeues = %d, want 1: a generic sync failure must be retried with backoff", n)
	}
}

// TestProcessNextWorkItem_UpdateFailureRetries verifies that a status-store
// update failure is returned through the workqueue retry path, not only from
// a direct sync call.
func TestProcessNextWorkItem_UpdateFailureRetries(t *testing.T) {
	ctx := context.Background()
	base := memory.New()
	id := readIdentity("default", "cm-update-retry")
	seedReadDesire(t, base, id, "owner-1")
	updateErr := errors.New("status store unavailable")
	failing := &erroringStatusClient{Client: desiretest.New(base, testManagementCluster), err: updateErr}
	obj := newUnstructuredConfigMap("cm-update-retry", "default", map[string]any{testDataKey: "v"})

	c := New(failing, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	seedInformer(c, id, newLister(t, configMapGVR, obj), true)
	queue := c.queue
	defer queue.ShutDown()
	queue.Add(id)

	if !c.processNextWorkItem(ctx) {
		t.Fatal("processNextWorkItem() = false, want true (queue not shut down)")
	}
	if n := queue.NumRequeues(id); n != 1 {
		t.Errorf("NumRequeues = %d, want 1: status update failure must trigger a retry", n)
	}
	if got := c.FailedStatusWrites(); got != 1 {
		t.Errorf("failed status writes = %d, want 1", got)
	}
}

// An absent Kubernetes object emits no watch event after an API outage. The
// rate-limited retry must be sufficient to record its observation after recovery.
func TestPendingReadRecoversAfterClientRetryExhaustion(t *testing.T) {
	base := memory.New()
	id := readIdentity("default", "absent")
	seedReadDesire(t, base, id, "owner")
	failing := &getErroringStatusClient{Client: desiretest.New(base, testManagementCluster), err: client.ErrRetryExhausted}
	c := New(failing, newFakeDynamicClient(t), newTestMapper(), testManagementCluster, time.Hour)
	queue := c.queue
	defer queue.ShutDown()
	queue.Add(id)
	require.True(t, c.processNextWorkItem(t.Context()))
	require.Equal(t, 1, queue.NumRequeues(id))
	c.client = desiretest.New(base, testManagementCluster)
	require.Eventually(t, func() bool { return queue.Len() == 1 }, time.Second, time.Millisecond)
	require.True(t, c.processNextWorkItem(t.Context()))
	got, err := base.GetReadDesire(t.Context(), id)
	require.NoError(t, err)
	condition := findCondition(got.Status.Status, desire.TypeSuccessful)
	require.NotNil(t, condition)
	require.Equal(t, desire.ReasonNotFound, condition.Reason)
}
