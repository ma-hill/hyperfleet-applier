// Package applydesire reconciles ApplyDesires against the local kube-apiserver.
// A Reconciler is bound to one management cluster and applies listed desires
// via SSA, recording the result as status.
package applydesire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	hflog "github.com/openshift-hyperfleet/hyperfleet-logger"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"

	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/controllers/util"
	"github.com/openshift-hyperfleet/hyperfleet-applier/internal/reconciler"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	desireclient "github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
)

// fieldManager is the single global SSA field manager for the applier,
// per the single-writer ownership model.
const fieldManager = "hyperfleet-applier"

const (
	// applyTimeout bounds a single SSA Apply call so a hung apiserver
	// cannot stall an entire RunOnce pass indefinitely.
	applyTimeout = 30 * time.Second
)

// specLister is the read-only SpecStore surface the reconciler needs.
type specLister interface {
	ListApplyDesires(ctx context.Context, managementCluster string) ([]desire.ApplyDesire, error)
	GetApplyDesire(ctx context.Context, id desire.Identity) (desire.ApplyDesire, error)
}

type statusWriter interface {
	UpdateApplyDesireStatus(
		ctx context.Context, id desire.Identity, status desire.Status, version int64,
	) (desire.ApplyDesire, error)
}

type ApplyReconciler struct {
	spec              specLister
	status            statusWriter
	dyn               dynamic.Interface
	mapper            meta.RESTMapper
	client            *desireclient.Client
	managementCluster string
	applyTimeout      time.Duration
}

// New builds a ApplyReconciler for one management cluster.
// mapper resolves GVKs for SSA; discovery cache ownership stays with the host.
func New(
	spec specLister,
	status statusWriter,
	dyn dynamic.Interface,
	mapper meta.RESTMapper,
	managementCluster string, client ...*desireclient.Client) *ApplyReconciler {

	applyReconciler := &ApplyReconciler{
		spec:              spec,
		status:            status,
		dyn:               dyn,
		mapper:            mapper,
		managementCluster: managementCluster,
		applyTimeout:      applyTimeout,
	}
	if len(client) > 0 {
		applyReconciler.client = client[0]
	}

	return applyReconciler
}

// RunOnce lists every ApplyDesire in the partition and reconciles each.
// Ordinary apply failures are recorded in status and excluded from the returned
// error; only non-conflict status-write failures are joined. Context
// cancellation aborts immediately and is not written as status.
// The caller owns the poll loop; RunOnce is one pass.
func (r *ApplyReconciler) RunOnce(ctx context.Context) error {
	desires, err := r.listDesires(ctx)
	if err != nil {
		return err
	}

	var errs []error
	for _, d := range desires {
		// Do not record shutdown as a per-desire failure.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("apply: reconcile aborted for management cluster %q: %w", r.managementCluster, ctxErr)
		}
		// Handles deadlineExceeded, context canceled, and stale leadership.
		// The stale gate cancels the run context too, but classifying the
		// error here aborts the pass without logging a failure per desire.
		if reconcileErr := r.reconcileOne(ctx, d); reconcileErr != nil {
			if errors.Is(reconcileErr, context.Canceled) || errors.Is(reconcileErr, context.DeadlineExceeded) ||
				errors.Is(reconcileErr, reconciler.ErrLeadershipStale) {
				return fmt.Errorf(
					"apply: reconcile desire %s: %w",
					util.DescribeIdentity(d.Identity), reconcileErr,
				)
			}
			// WithResourceID carries a display-only identity string.
			logCtx := hflog.WithResourceType(ctx, "apply_desire")
			logCtx = hflog.WithResourceID(logCtx, util.DescribeIdentity(d.Identity))
			slog.ErrorContext(logCtx, "apply: reconcile failed",
				"identity", d.Identity,
				"error", reconcileErr,
			)
			errs = append(errs, reconcileErr)
		}
	}

	return errors.Join(errs...)
}

// listDesires returns every ApplyDesire currently listed for the partition,
// from whichever source this reconciler is bound to: the desire store
// gateway (one ListReferences call plus one GetApplyDesire per reference)
// when the client is set, or the SpecStore otherwise. A failure partway
// through the gateway path aborts the whole list rather than skipping a
// reference: RunOnce must see either the complete set or none of it, or a
// desire that failed to fetch would be silently skipped this pass.
func (r *ApplyReconciler) listDesires(ctx context.Context) ([]desire.ApplyDesire, error) {
	if r.client == nil {
		desires, err := r.spec.ListApplyDesires(ctx, r.managementCluster)
		if err != nil {
			return nil, fmt.Errorf("apply: list apply desires for management cluster %q: %w", r.managementCluster, err)
		}
		return desires, nil
	}

	references, err := r.client.ListReferences(ctx, desire.TypeApply)
	if err != nil {
		return nil, fmt.Errorf("apply: list references for partition %q: %w", r.managementCluster, err)
	}
	desires := make([]desire.ApplyDesire, 0, len(references))
	for _, ref := range references {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("apply: reconcile aborted for partition %q: %w", r.managementCluster, ctxErr)
		}
		d, err := r.client.GetApplyDesire(ctx, ref.Identity)
		if err != nil {
			return nil, fmt.Errorf("apply: get apply desire for partition %q: %w", r.managementCluster, err)
		}
		desires = append(desires, d)
	}
	return desires, nil
}

// reconcileOne parses d, resolves its target, applies it via SSA, and writes
// the resulting status. It never mutates the SpecStore.
func (r *ApplyReconciler) reconcileOne(ctx context.Context, d desire.ApplyDesire) error {
	newStatus, err := r.applyToCluster(ctx, d)
	if err != nil {
		if errors.Is(err, desire.ErrNotFound) {
			// The ApplyDesire was removed (e.g. superseded by a DeleteDesire)
			// between listing and applying; nothing to apply or record.
			slog.DebugContext(ctx, "apply: desire deleted before apply, skipping",
				"identity", d.Identity,
			)
			return nil
		}
		// Cancellation aborts the pass instead of writing status.
		return err
	}

	if util.Equal(newStatus, d.Status) {
		return nil
	}

	// The status write goes to the same backend the record was read from:
	// the gateway client when enabled, the Redis StatusStore otherwise.
	// Both enforce the Version CAS and surface ErrVersionConflict, so the
	// benign-race handling below is shared.
	if r.client != nil {
		err = r.client.WriteApplyStatus(ctx, d.Identity, newStatus, d.Version)
	} else {
		_, err = r.status.UpdateApplyDesireStatus(ctx, d.Identity, newStatus, d.Version)
	}
	if err != nil {
		if errors.Is(err, desire.ErrVersionConflict) {
			// Benign race; the next poll retries with the fresh version.
			slog.DebugContext(ctx, "apply: status write lost a version race, will retry next pass",
				"identity", d.Identity,
			)
			return nil
		}
		return fmt.Errorf("apply: write status for %s: %w", util.DescribeIdentity(d.Identity), err)
	}
	return nil
}

// applyToCluster returns the status to persist and, separately, an error.
// Context cancellation and GetApplyDesire-returned errors (the desire vanished from the
// SpecStore before it could be applied) return a non-nil
// error for reconcileOne to handle as control flow; all other outcomes are encoded as
// status conditions.
func (r *ApplyReconciler) applyToCluster(ctx context.Context, d desire.ApplyDesire) (desire.Status, error) {
	obj := &unstructured.Unstructured{}
	if err := json.Unmarshal(d.Spec.KubeContent, obj); err != nil {
		return preCheckFailed(d.Status, d.Generation, fmt.Sprintf(
			"apply: manifest could not be decoded as a Kubernetes object (invalid JSON or missing kind): %v", err,
		)), nil
	}
	if obj.GetAPIVersion() == "" || obj.GetKind() == "" || obj.GetName() == "" {
		return preCheckFailed(d.Status, d.Generation, "apply: manifest is missing apiVersion, kind, or metadata.name"), nil
	}

	gvk := obj.GroupVersionKind()
	mapping, err := r.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil && meta.IsNoMatchError(err) {
		// The resource may have just been installed (e.g. a new CRD) after
		// the mapper's discovery cache was already populated - reset and
		// retry once before giving up.
		if resettable, ok := r.mapper.(meta.ResettableRESTMapper); ok {
			resettable.Reset()
		}
		mapping, err = r.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	}
	if err != nil {
		return preCheckFailed(d.Status, d.Generation, fmt.Sprintf("apply: no resource mapping for %s: %v", gvk, err)), nil
	}
	if err := checkApplyTarget(d.Identity, obj, mapping); err != nil {
		return preCheckFailed(d.Status, d.Generation, err.Error()), nil
	}

	ri := r.dyn.Resource(mapping.Resource)
	var resourceClient dynamic.ResourceInterface = ri
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		resourceClient = ri.Namespace(d.Identity.Namespace)
	}

	if err := ctx.Err(); err != nil {
		return desire.Status{}, fmt.Errorf("apply %s: %w", util.DescribeIdentity(d.Identity), err)
	}
	// Lease freshness: a stalled-and-resumed leader must not issue SSA even
	// though its context is not canceled yet (HYPERFLEET-1777).
	if err := reconciler.CanWrite(ctx); err != nil {
		return desire.Status{}, fmt.Errorf("apply %s: %w", util.DescribeIdentity(d.Identity), err)
	}
	// The write context is capped at the last successful renewal plus the
	// freshness bound, so the request cannot be sent or stay in flight past
	// that point even if the process pauses right after the check.
	applyCtx, cancel := reconciler.WriteContext(ctx, r.applyTimeout)
	defer cancel()
	if _, err := resourceClient.Apply(applyCtx, d.Identity.Name, obj, metav1.ApplyOptions{
		FieldManager: fieldManager,
		Force:        true,
	}); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Abort instead of recording shutdown as KubeAPIError.
			return desire.Status{}, fmt.Errorf("apply %s: %w", util.DescribeIdentity(d.Identity), ctxErr)
		}
		// A request aborted by the freshness cap means leadership went stale
		// between the gate check and the call: control flow, not a desire
		// failure.
		if gateErr := reconciler.CanWrite(ctx); gateErr != nil {
			return desire.Status{}, fmt.Errorf("apply %s: %w", util.DescribeIdentity(d.Identity), gateErr)
		}
		return applyFailed(d.Status, d.Generation, err), nil
	}
	return applied(d.Status, d.Generation), nil
}

// checkApplyTarget rejects manifests that target a different object than id.
// An omitted manifest namespace is allowed; apply uses Identity.Namespace.
func checkApplyTarget(id desire.Identity, obj *unstructured.Unstructured, mapping *meta.RESTMapping) error {
	gvr := mapping.Resource
	if gvr.Group != id.Group || gvr.Resource != id.Resource {
		return fmt.Errorf(
			"apply: manifest resource %q/%q does not match identity %q/%q",
			gvr.Group, gvr.Resource, id.Group, id.Resource,
		)
	}
	if obj.GetName() != id.Name {
		return fmt.Errorf("apply: manifest name %q does not match identity name %q", obj.GetName(), id.Name)
	}
	if mapping.Scope.Name() == meta.RESTScopeNameNamespace {
		if id.Namespace == "" {
			return fmt.Errorf(
				"apply: identity namespace must not be empty for namespaced resource %q", id.Name,
			)
		}
		if ns := obj.GetNamespace(); ns != "" && ns != id.Namespace {
			return fmt.Errorf(
				"apply: manifest namespace %q does not match identity namespace %q", ns, id.Namespace,
			)
		}
	} else if id.Namespace != "" {
		// Require one identity per cluster-scoped object.
		return fmt.Errorf(
			"apply: identity namespace %q must be empty for cluster-scoped resource %q", id.Namespace, id.Name,
		)
	}
	return nil
}
