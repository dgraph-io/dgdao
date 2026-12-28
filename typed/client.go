/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package typed

import (
	"context"

	"github.com/dgraph-io/dgdao"
	"github.com/dolan-in/dgman/v2"
)

// Client provides type-safe operations on records of type T.
type Client[T any] struct{ conn dgdao.ClientCore }

// NewClient binds a record type to conn.
func NewClient[T any](conn dgdao.ClientCore) *Client[T] { return &Client[T]{conn: conn} }

// InTxn borrows tx for every operation, including edge queries.
func (c *Client[T]) InTxn(tx *dgdao.Txn) *ClientTxn[T] {
	bound := dgdao.InTxn(tx)
	return &ClientTxn[T]{client: NewClient[T](txnCore{bound}), ctx: bound.Context()}
}

// Get loads the T with the given UID.
func (c *Client[T]) Get(ctx context.Context, uid string) (rec *T, err error) {
	ctx, span := currentTracer().StartSpan(ctx, "get", entityName[T]())
	defer func() { span.End(err) }()
	var out T
	if err = c.conn.Get(ctx, &out, uid); err != nil {
		return nil, err
	}
	return &out, nil
}

// Mutate sets the supplied fields and writes a newly assigned UID back to rec.
func (c *Client[T]) Mutate(ctx context.Context, rec *T) (err error) {
	ctx, span := currentTracer().StartSpan(ctx, "mutate", entityName[T]())
	defer func() { span.End(err) }()
	return c.conn.Mutate(ctx, rec)
}

// Upsert matches records without UIDs on the first field tagged unique or upsert.
// If you name eligible predicates, it uses the last of those fields in declaration order.
func (c *Client[T]) Upsert(ctx context.Context, rec *T, predicates ...string) (err error) {
	ctx, span := currentTracer().StartSpan(ctx, "upsert", entityName[T]())
	defer func() { span.End(err) }()
	return c.conn.Upsert(ctx, rec, predicates...)
}

// GetOrInsert atomically gets the T matching the upsert predicates, or
// inserts rec when none exists, returning the resulting record and
// loaded=true when one already existed. Concurrent callers racing on the same
// key elect a single winner: exactly one inserts; the rest load the winner's
// record. Use it for idempotent creation — "ensure this record exists". With
// no predicates, the first field tagged dgraph:"upsert" is used.
// (cf. sync.Map.LoadOrStore)
func (c *Client[T]) GetOrInsert(ctx context.Context, rec *T, predicates ...string) (out *T, loaded bool, err error) {
	ctx, span := currentTracer().StartSpan(ctx, "getOrInsert", entityName[T]())
	defer func() { span.End(err) }()
	loaded, err = c.conn.GetOrInsert(ctx, rec, predicates...)
	if err != nil {
		return nil, false, err
	}
	return rec, loaded, nil
}

// GetAndDelete atomically reads the T whose key predicate equals key and
// deletes it, returning (nil, false, nil) when none matched. Concurrent
// callers racing on the same key elect a single winner: exactly one observes
// loaded=true. Use it to consume single-use records — OAuth2 state and
// authorization codes, JTI replay protection — where the read must also
// invalidate; compose it into an InTxn when the consume must commit together
// with other writes. With no predicates, the first field tagged
// dgraph:"upsert" is used. (cf. sync.Map.LoadAndDelete)
func (c *Client[T]) GetAndDelete(ctx context.Context, key any, predicates ...string) (rec *T, loaded bool, err error) {
	ctx, span := currentTracer().StartSpan(ctx, "getAndDelete", entityName[T]())
	defer func() { span.End(err) }()
	var out T
	loaded, err = c.conn.GetAndDelete(ctx, &out, key, predicates...)
	if err != nil || !loaded {
		return nil, loaded, err
	}
	return &out, true, nil
}

// DeleteNode removes the T with the given UID.
func (c *Client[T]) DeleteNode(ctx context.Context, uid string) (err error) {
	ctx, span := currentTracer().StartSpan(ctx, "deleteNode", entityName[T]())
	defer func() { span.End(err) }()
	return c.conn.DeleteNode(ctx, uid)
}

// Query returns a typed query builder for T. conn and ctx are carried so the
// builder can run a WhereEdge pre-pass (see Query.WhereEdge) if one is needed.
func (c *Client[T]) Query(ctx context.Context) *Query[T] {
	var z T
	q := &Query[T]{conn: c.conn, ctx: ctx}
	if conn, ok := c.conn.(interface {
		QueryWithError(context.Context, any) (*dgman.Query, error)
	}); ok {
		q.q, q.initErr = conn.QueryWithError(ctx, &z)
	} else {
		q.q = c.conn.Query(ctx, &z)
	}
	return q
}

// QueryRaw executes a raw DQL query with optional variables on the backing
// conn. On a transaction-scoped client the query reads within the
// transaction (read-your-writes).
func (c *Client[T]) QueryRaw(ctx context.Context, q string, vars map[string]string) (out []byte, err error) {
	ctx, span := currentTracer().StartSpan(ctx, "queryRaw", entityName[T]())
	defer func() { span.End(err) }()
	return c.conn.QueryRaw(ctx, q, vars)
}

// defaultPageSize is the page size Query.IterNodes uses to page through
// results.
const defaultPageSize = 50

// Mutation starts explicit field changes for one or more records.
func (c *Client[T]) Mutation(ctx context.Context) *dgdao.Mutation { return c.conn.Mutation(ctx) }
