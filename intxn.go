/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao

import (
	"context"
	"errors"
	"fmt"

	"github.com/dolan-in/dgman/v2"
)

// ClientTxn borrows the transaction without exposing Commit or Discard.
type ClientTxn struct{ *txnOps }

// InTxn binds operations to tx. A nil transaction reports an error on use.
func InTxn(tx *Txn) *ClientTxn {
	if tx == nil {
		return &ClientTxn{&txnOps{ctx: context.Background(), initErr: errors.New("InTxn: nil Txn")}}
	}
	return &ClientTxn{&tx.txnOps}
}

func (c client) InTxn(tx *Txn) *ClientTxn { return InTxn(tx) }

// Mutate stages a validated record write without changing the schema or generating shadow vectors.
func (t *txnOps) Mutate(obj any) error {
	return t.stage(obj, func(o any) ([]string, error) { return t.txn.MutateBasic(o) })
}

// Upsert reuses a matching record when the supplied record lacks a UID.
func (t *txnOps) Upsert(obj any, predicates ...string) error {
	return t.stage(obj, func(o any) ([]string, error) { return t.txn.Upsert(o, predicates...) })
}

// GetOrInsert loads a matching record or stages a new one.
func (t *txnOps) GetOrInsert(obj any, predicates ...string) (loaded bool, err error) {
	if err := t.err(); err != nil {
		return false, err
	}
	obj = AsRecord(obj)
	if err := checkPointer(obj); err != nil {
		return false, err
	}
	// Apply defaults before validation, so a defaulted field can satisfy a
	// validate:"required" rule — matching the single-shot ordering.
	if err := t.c.applyDefaults(t.ctx, obj); err != nil {
		return false, err
	}
	if err := t.c.validateStruct(t.ctx, obj); err != nil {
		return false, err
	}
	uids, err := t.txn.MutateOrGet(obj, predicates...)
	if err != nil {
		if uniqueErr := parseUniqueError(err); uniqueErr != nil {
			return false, uniqueErr
		}
		return false, err
	}
	// MutateOrGet returns created UIDs only; empty => an existing node matched.
	return len(uids) == 0, nil
}

// GetAndDelete reads and stages deletion of a matching record. The owner handles commit conflicts.
func (t *txnOps) GetAndDelete(obj any, key any, predicates ...string) (loaded bool, err error) {
	if err := t.err(); err != nil {
		return false, err
	}
	obj = AsRecord(obj)
	if err := checkPointer(obj); err != nil {
		return false, err
	}

	pred := ""
	if len(predicates) > 0 {
		pred = predicates[0]
	} else {
		pred = firstUpsertPredicate(obj)
	}
	if pred == "" {
		return false, fmt.Errorf("GetAndDelete: no key predicate (pass one or tag a field dgraph:\"upsert\")")
	}
	// The key value is parameterized ($1), but the predicate name is
	// concatenated straight into the DQL filter; reject anything that is not a
	// plain Dgraph predicate identifier before it reaches the filter.
	if !isValidPredicateName(pred) {
		return false, fmt.Errorf("GetAndDelete: invalid key predicate %q (allowed: letters, digits, '_', '.', '-')", pred)
	}

	getErr := t.txn.Get(obj).
		Filter("eq("+pred+", $1)", key).
		All(t.c.options.maxEdgeTraversal).
		Node()
	if getErr != nil {
		if errors.Is(getErr, dgman.ErrNodeNotFound) {
			// Honor the contract: obj is zero when loaded=false.
			zeroValue(obj)
			return false, nil
		}
		return false, getErr
	}

	uid := uidOf(obj)
	if uid == "" {
		return false, fmt.Errorf("GetAndDelete: matched a node but read no UID; the model needs a string UID field")
	}
	if delErr := t.txn.DeleteNode(uid); delErr != nil {
		return false, delErr
	}
	return true, nil
}

func (t *txnOps) stage(obj any, write func(any) ([]string, error)) error {
	if err := t.err(); err != nil {
		return err
	}
	obj = AsRecord(obj)
	if err := t.c.applyDefaults(t.ctx, obj); err != nil {
		return err
	}
	if err := t.c.validateStruct(t.ctx, obj); err != nil {
		return err
	}
	if _, err := write(obj); err != nil {
		if uniqueErr := parseUniqueError(err); uniqueErr != nil {
			return uniqueErr
		}
		return err
	}
	return nil
}
