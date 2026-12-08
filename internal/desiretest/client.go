// Package desiretest adapts an in-memory desire store to the reconcile
// controllers' Desire Store client surfaces: reference lists, per-record
// GETs, and status writes. It exists for tests - the controllers depend on
// narrow unexported interfaces that the concrete remote client satisfies in
// production, and this fake is the store-backed stand-in for the same seams.
//
// Mirrors the adapter's internal/desireclient/desiretest: one type, wrapping
// *memory.Store, satisfying every controller's client interface.
package desiretest

import (
	"context"
	"fmt"

	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/client"
	"github.com/openshift-hyperfleet/hyperfleet-applier/pkg/desire/store/memory"
)

// Client projects a memory store into the controllers' client shape. The
// methods below intentionally select through the embedded Store (c.Store.X):
// the bare selector would resolve to the Client's own override and recurse.
// Hidden injects a per-identity error (typically desire.ErrNotFound) to
// simulate a record vanishing between list and GET, or a failed GET.
// ListErr, when set, fails every list.
type Client struct {
	*memory.Store
	Hidden  map[desire.Identity]error
	ListErr error
	// ManagementCluster is the partition the lists filter by.
	ManagementCluster string
}

// New wraps store for the given management-cluster partition.
func New(store *memory.Store, managementCluster string) *Client {
	return &Client{Store: store, ManagementCluster: managementCluster, Hidden: map[desire.Identity]error{}}
}

// Hide makes subsequent GETs of id return err, like a record that vanished
// between the list and the per-record fetch.
func (c *Client) Hide(id desire.Identity, err error) {
	c.Hidden[id] = err
}

func (c *Client) hidden(id desire.Identity) error {
	return c.Hidden[id]
}

// ListReferences projects the store's full-record lists into references:
// identity, version, and - for read desires - the target version. No
// content crosses this boundary, matching the remote client's contract.
func (c *Client) ListReferences(
	ctx context.Context, kind desire.DesireType,
) ([]client.Reference, error) {
	if c.ListErr != nil {
		return nil, c.ListErr
	}
	var refs []client.Reference
	appendRefs := func(id desire.Identity, version int64, targetVersion string) {
		refs = append(refs, client.Reference{Identity: id, Version: version, TargetVersion: targetVersion})
	}
	switch kind {
	case desire.TypeApply:
		desires, err := c.Store.ListApplyDesires(ctx, c.ManagementCluster) //nolint:staticcheck // QF1008: see type comment
		if err != nil {
			return nil, err
		}
		for _, d := range desires {
			appendRefs(d.Identity, d.Version, "")
		}
	case desire.TypeDelete:
		desires, err := c.Store.ListDeleteDesires(ctx, c.ManagementCluster) //nolint:staticcheck // QF1008: see type comment
		if err != nil {
			return nil, err
		}
		for _, d := range desires {
			appendRefs(d.Identity, d.Version, "")
		}
	case desire.TypeRead:
		desires, err := c.Store.ListReadDesires(ctx, c.ManagementCluster) //nolint:staticcheck // QF1008: see type comment
		if err != nil {
			return nil, err
		}
		for _, d := range desires {
			appendRefs(d.Identity, d.Version, d.TargetVersion)
		}
	default:
		return nil, fmt.Errorf("unknown desire type %q", kind)
	}
	return refs, nil
}

func (c *Client) GetApplyDesire(ctx context.Context, id desire.Identity) (desire.ApplyDesire, error) {
	if err := c.hidden(id); err != nil {
		return desire.ApplyDesire{}, err
	}
	return c.Store.GetApplyDesire(ctx, id) //nolint:staticcheck // QF1008: see type comment
}

func (c *Client) GetDeleteDesire(ctx context.Context, id desire.Identity) (desire.DeleteDesire, error) {
	if err := c.hidden(id); err != nil {
		return desire.DeleteDesire{}, err
	}
	return c.Store.GetDeleteDesire(ctx, id) //nolint:staticcheck // QF1008: see type comment
}

func (c *Client) GetReadDesire(ctx context.Context, id desire.Identity) (desire.ReadDesire, error) {
	if err := c.hidden(id); err != nil {
		return desire.ReadDesire{}, err
	}
	return c.Store.GetReadDesire(ctx, id) //nolint:staticcheck // QF1008: see type comment
}

func (c *Client) WriteApplyStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	_, err := c.Store.UpdateApplyDesireStatus(ctx, id, status, version) //nolint:staticcheck // QF1008: see type comment
	return err
}

func (c *Client) WriteDeleteStatus(
	ctx context.Context, id desire.Identity, status desire.Status, version int64,
) error {
	_, err := c.Store.UpdateDeleteDesireStatus(ctx, id, status, version) //nolint:staticcheck // QF1008: see type comment
	return err
}

func (c *Client) WriteReadStatus(
	ctx context.Context, id desire.Identity, status desire.ReadStatus,
) error {
	_, err := c.Store.UpdateReadDesireStatus(ctx, id, status) //nolint:staticcheck // QF1008: see type comment
	return err
}
