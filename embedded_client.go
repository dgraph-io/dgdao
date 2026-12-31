/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao

import (
	"context"
	"fmt"
	"strings"

	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/dgraph-io/dgraph/v25/x"
	"google.golang.org/grpc"
)

// embeddedDgraphClient implements api.DgraphClient by routing calls to the embedded Engine.
// This allows dgman and dgo to work seamlessly with the embedded Dgraph.
type embeddedDgraphClient struct {
	engine *Engine
	ns     *Namespace
}

// newEmbeddedDgraphClient creates a new embedded client for the given namespace.
func newEmbeddedDgraphClient(engine *Engine, ns *Namespace) *embeddedDgraphClient {
	return &embeddedDgraphClient{
		engine: engine,
		ns:     ns,
	}
}

func (c *embeddedDgraphClient) Login(
	ctx context.Context,
	in *api.LoginRequest,
	opts ...grpc.CallOption,
) (*api.Response, error) {
	// For embedded mode, login is a no-op (no auth required)
	return &api.Response{}, nil
}

func (c *embeddedDgraphClient) Query(
	ctx context.Context,
	in *api.Request,
	opts ...grpc.CallOption,
) (*api.Response, error) {
	// Attach namespace context
	ctx = x.AttachNamespace(ctx, c.ns.ID())

	// For requests with both query and mutations (upsert case)
	if len(in.Mutations) > 0 && strings.TrimSpace(in.Query) != "" {
		return c.engine.upsert(ctx, c.ns, in)
	}

	// Simple mutation (no query)
	if len(in.Mutations) > 0 {
		uids, err := c.ns.Mutate(ctx, in.Mutations)
		if err != nil {
			return nil, err
		}
		// Convert uids map to response format
		// dgman expects keys without the "_:" prefix (it strips prefix when looking up)
		uidStrings := make(map[string]string)
		for k, v := range uids {
			key := k
			if strings.HasPrefix(k, "_:") {
				key = k[2:] // strip "_:" prefix
			}
			uidStrings[key] = fmt.Sprintf("0x%x", v)
		}
		return &api.Response{
			Uids: uidStrings,
			Txn:  &api.TxnContext{StartTs: in.StartTs},
		}, nil
	}

	// Read the latest embedded writes but keep dgo's transaction timestamp stable.
	resp, err := c.engine.query(ctx, c.ns, in.Query, in.Vars)
	if in.StartTs != 0 && resp.GetTxn() != nil {
		resp.Txn.StartTs = in.StartTs
	}
	return resp, err
}

func (c *embeddedDgraphClient) Alter(
	ctx context.Context,
	in *api.Operation,
	opts ...grpc.CallOption,
) (*api.Payload, error) {
	if c.engine.readOnly {
		return nil, ErrReadOnly
	}
	if in.DropAll {
		if err := c.engine.DropAll(ctx); err != nil {
			return nil, err
		}
		return &api.Payload{}, nil
	}
	if in.DropOp == api.Operation_DATA {
		if err := c.engine.dropData(ctx, c.ns); err != nil {
			return nil, err
		}
		return &api.Payload{}, nil
	}
	if in.DropAttr != "" {
		if err := c.engine.dropPredicate(ctx, c.ns, in.DropAttr); err != nil {
			return nil, err
		}
		return &api.Payload{}, nil
	}
	if in.Schema != "" {
		if err := c.engine.alterSchema(ctx, c.ns, in.Schema); err != nil {
			return nil, err
		}
	}
	return &api.Payload{}, nil
}

func (c *embeddedDgraphClient) CommitOrAbort(
	ctx context.Context,
	in *api.TxnContext,
	opts ...grpc.CallOption,
) (*api.TxnContext, error) {
	return c.engine.commitOrAbort(ctx, c.ns, in)
}

func (c *embeddedDgraphClient) CheckVersion(
	ctx context.Context,
	in *api.Check,
	opts ...grpc.CallOption,
) (*api.Version, error) {
	return &api.Version{Tag: "embedded"}, nil
}

func (c *embeddedDgraphClient) RunDQL(
	ctx context.Context,
	in *api.RunDQLRequest,
	opts ...grpc.CallOption,
) (*api.Response, error) {
	return c.engine.query(ctx, c.ns, in.DqlQuery, in.Vars)
}

func (c *embeddedDgraphClient) AllocateIDs(
	ctx context.Context,
	in *api.AllocateIDsRequest,
	opts ...grpc.CallOption,
) (*api.AllocateIDsResponse, error) {
	if c.engine.readOnly {
		return nil, ErrReadOnly
	}
	// Not used in embedded mode - UIDs are allocated during mutation
	return &api.AllocateIDsResponse{}, nil
}

func (c *embeddedDgraphClient) UpdateExtSnapshotStreamingState(
	ctx context.Context,
	in *api.UpdateExtSnapshotStreamingStateRequest,
	opts ...grpc.CallOption,
) (*api.UpdateExtSnapshotStreamingStateResponse, error) {
	if c.engine.readOnly {
		return nil, ErrReadOnly
	}
	// Not supported in embedded mode
	return &api.UpdateExtSnapshotStreamingStateResponse{}, nil
}

func (c *embeddedDgraphClient) StreamExtSnapshot(
	ctx context.Context,
	opts ...grpc.CallOption,
) (api.Dgraph_StreamExtSnapshotClient, error) {
	// Not supported in embedded mode
	return nil, nil
}

func (c *embeddedDgraphClient) CreateNamespace(
	ctx context.Context,
	in *api.CreateNamespaceRequest,
	opts ...grpc.CallOption,
) (*api.CreateNamespaceResponse, error) {
	ns, err := c.engine.CreateNamespace()
	if err != nil {
		return nil, err
	}
	return &api.CreateNamespaceResponse{Namespace: ns.ID()}, nil
}

func (c *embeddedDgraphClient) DropNamespace(
	ctx context.Context,
	in *api.DropNamespaceRequest,
	opts ...grpc.CallOption,
) (*api.DropNamespaceResponse, error) {
	if c.engine.readOnly {
		return nil, ErrReadOnly
	}
	// Not implemented yet
	return &api.DropNamespaceResponse{}, nil
}

func (c *embeddedDgraphClient) ListNamespaces(
	ctx context.Context,
	in *api.ListNamespacesRequest,
	opts ...grpc.CallOption,
) (*api.ListNamespacesResponse, error) {
	// Not implemented yet
	return &api.ListNamespacesResponse{}, nil
}
