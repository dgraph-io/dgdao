/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao

import (
	"context"
	"errors"

	"github.com/dgraph-io/dgo/v250"
	"github.com/dolan-in/dgman/v2"
)

// Txn owns a read-write transaction. Defer Discard and call Commit on success.
// Embedded Dgraph commits each successful write independently.
type Txn struct {
	txnOps
	conn   *dgo.Dgraph
	closed bool
}

type txnOps struct {
	c       client
	ctx     context.Context
	txn     *dgman.TxnContext
	initErr error
}

// Err reports a transaction setup error or cancellation of its context.
func (t *txnOps) Err() error {
	if t.initErr != nil {
		return t.initErr
	}
	return t.ctx.Err()
}

// Context returns the context passed to NewTxn.
func (t *txnOps) Context() context.Context { return t.ctx }

// NewTxn starts a transaction against the existing schema. Setup errors surface on use.
func (c client) NewTxn(ctx context.Context) *Txn {
	t := &Txn{txnOps: txnOps{c: c, ctx: ctx}}
	conn, err := c.pool.get()
	if err != nil {
		c.logger.Error(err, "Failed to get client from pool")
		t.initErr = err
		return t
	}
	t.conn = conn
	// No SetCommitNow: mutations stage on the transaction until Commit.
	t.txn = dgman.NewTxnContext(ctx, conn)
	return t
}

// Query reads from the transaction, including its staged writes.
// If setup failed, Query returns nil and Err reports the cause.
func (t *txnOps) Query(model any) *dgman.Query {
	if t.initErr != nil || t.txn == nil {
		return nil
	}
	model = AsRecord(model)
	return t.txn.Get(model).All(t.c.options.maxEdgeTraversal)
}

// QueryRaw executes DQL with variables on the transaction.
func (t *txnOps) QueryRaw(q string, vars map[string]string) ([]byte, error) {
	if err := t.Err(); err != nil {
		return nil, err
	}
	resp, err := t.txn.Txn().QueryWithVars(t.ctx, q, vars)
	if err != nil {
		return nil, err
	}
	return resp.GetJson(), nil
}

// Get reads one record by UID.
func (t *txnOps) Get(obj any, uid string) error {
	if err := t.Err(); err != nil {
		return err
	}
	obj = AsRecord(obj)
	if err := checkPointer(obj); err != nil {
		return err
	}
	return t.txn.Get(obj).UID(uid).All(t.c.options.maxEdgeTraversal).Node()
}

// DeleteEdge stages deletion of an edge from node uid over predicate. With no
// targetUIDs, every edge of that predicate is deleted; otherwise only the named
// target edges are removed.
func (t *Txn) DeleteEdge(uid, predicate string, targetUIDs ...string) error {
	if err := t.Err(); err != nil {
		return err
	}
	return t.txn.DeleteEdge(uid, predicate, targetUIDs...)
}

// DeleteNode stages deletion of one or more nodes by UID, removing all of their
// predicates.
func (t *txnOps) DeleteNode(uids ...string) error {
	if err := t.Err(); err != nil {
		return err
	}
	return t.txn.DeleteNode(uids...)
}

// DeleteQuery sends a conditional delete on the server and returns the pre-delete results.
func (t *Txn) DeleteQuery(query *dgman.QueryBlock, params ...*dgman.DeleteParams) (dgman.DeleteQuery, error) {
	if err := t.Err(); err != nil {
		return dgman.DeleteQuery{}, err
	}
	if t.c.engine != nil {
		return dgman.DeleteQuery{}, errors.New("DeleteQuery requires a Dgraph server")
	}
	if query == nil {
		return dgman.DeleteQuery{}, errors.New("DeleteQuery requires a query")
	}
	for _, param := range params {
		if param == nil {
			return dgman.DeleteQuery{}, errors.New("DeleteQuery requires non-nil parameters")
		}
	}
	return t.txn.DeleteQuery(query, params...)
}

// Commit commits the transaction's staged mutations and returns the pooled
// connection. After Commit the Txn must not be reused.
func (t *Txn) Commit() error {
	if err := t.Err(); err != nil {
		t.Discard()
		return err
	}
	err := t.txn.Commit()
	t.release()
	return err
}

// Discard abandons the transaction's staged mutations and returns the pooled
// connection. It is safe to call after Commit (a no-op) and is the correct
// deferred cleanup for every path.
func (t *Txn) Discard() {
	if t.txn != nil {
		// The underlying dgo transaction tracks its finished state, so Discard
		// after a successful Commit is a no-op; any error here is not actionable.
		_ = t.txn.Discard()
	}
	t.release()
}

// release returns the pooled connection to the pool exactly once, guarding
// against the Commit-then-deferred-Discard double call.
func (t *Txn) release() {
	if t.closed {
		return
	}
	t.closed = true
	if t.conn != nil {
		t.c.pool.put(t.conn)
	}
}
