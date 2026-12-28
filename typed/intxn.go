/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package typed

import (
	"context"

	"github.com/dolan-in/dgman/v2"

	"github.com/dgraph-io/dgdao"
)

// ClientTxn uses the borrowed transaction's context and leaves commit to its owner.
type ClientTxn[T any] struct {
	client *Client[T]
	ctx    context.Context
}

func (c *ClientTxn[T]) Get(uid string) (*T, error) { return c.client.Get(c.ctx, uid) }
func (c *ClientTxn[T]) Mutate(rec *T) error        { return c.client.Mutate(c.ctx, rec) }
func (c *ClientTxn[T]) Mutation() *dgdao.Mutation  { return c.client.Mutation(c.ctx) }
func (c *ClientTxn[T]) Upsert(rec *T, predicates ...string) error {
	return c.client.Upsert(c.ctx, rec, predicates...)
}
func (c *ClientTxn[T]) GetOrInsert(rec *T, predicates ...string) (*T, bool, error) {
	return c.client.GetOrInsert(c.ctx, rec, predicates...)
}
func (c *ClientTxn[T]) GetAndDelete(key any, predicates ...string) (*T, bool, error) {
	return c.client.GetAndDelete(c.ctx, key, predicates...)
}
func (c *ClientTxn[T]) DeleteNode(uid string) error { return c.client.DeleteNode(c.ctx, uid) }
func (c *ClientTxn[T]) Query() *Query[T]            { return c.client.Query(c.ctx) }
func (c *ClientTxn[T]) QueryRaw(q string, vars map[string]string) ([]byte, error) {
	return c.client.QueryRaw(c.ctx, q, vars)
}

// txnCore adapts the borrowed transaction to ClientCore for the typed operations.
type txnCore struct{ tx *dgdao.ClientTxn }

func (c txnCore) Get(_ context.Context, obj any, uid string) error     { return c.tx.Get(obj, uid) }
func (c txnCore) Mutate(_ context.Context, obj any) error              { return c.tx.Mutate(obj) }
func (c txnCore) Upsert(_ context.Context, obj any, p ...string) error { return c.tx.Upsert(obj, p...) }
func (c txnCore) GetOrInsert(_ context.Context, obj any, p ...string) (bool, error) {
	return c.tx.GetOrInsert(obj, p...)
}
func (c txnCore) GetAndDelete(_ context.Context, obj, key any, p ...string) (bool, error) {
	return c.tx.GetAndDelete(obj, key, p...)
}
func (c txnCore) DeleteNode(_ context.Context, uids ...string) error { return c.tx.DeleteNode(uids...) }
func (c txnCore) Query(_ context.Context, obj any) *dgman.Query      { return c.tx.Query(obj) }
func (c txnCore) QueryRaw(_ context.Context, q string, vars map[string]string) ([]byte, error) {
	return c.tx.QueryRaw(q, vars)
}

func (c txnCore) Mutation(context.Context) *dgdao.Mutation { return c.tx.Mutation() }
