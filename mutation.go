/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"

	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/dgraph-io/dgraph/v25/dql"
	"github.com/dgraph-io/dgraph/v25/x"
)

// Mutation retains explicit field changes across calls to ApplyTo.
type Mutation struct {
	send func(*api.Mutation) error
	set  map[string]*api.Value
	del  map[string][]mutationTarget
	err  error
}

type mutationTarget struct {
	UID string `json:"uid"`
}

func (c client) Mutation(ctx context.Context) *Mutation {
	return &Mutation{send: func(mu *api.Mutation) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		dg, release, err := c.DgraphClient()
		if err != nil {
			return err
		}
		defer release()
		mu.CommitNow = true
		_, err = dg.NewTxn().Mutate(ctx, mu)
		return err
	}}
}

// Mutation stages changes on this transaction without committing it.
func (t *txnOps) Mutation() *Mutation {
	return &Mutation{send: func(mu *api.Mutation) error {
		if err := t.Err(); err != nil {
			return err
		}
		_, err := t.txn.Txn().Mutate(t.ctx, mu)
		return err
	}}
}

// Set assigns a non-null JSON scalar to predicate.
func (p *Mutation) Set(predicate string, value any) *Mutation {
	scalar, err := mutationScalar(value)
	if err != nil {
		p.err = fmt.Errorf("set %q: %w", predicate, err)
		return p
	}
	if p.set == nil {
		p.set = make(map[string]*api.Value)
	}
	p.set[predicate] = scalar
	return p
}

// Dgraph's JSON parser treats some strings as vectors or upsert expressions.
func mutationScalar(value any) (*api.Value, error) {
	var source reflect.Value
	seen := make(map[any]bool)
	for current := value; current != nil; {
		if _, custom := current.(json.Marshaler); custom {
			break
		}
		v := reflect.ValueOf(current)
		if v.Kind() != reflect.Pointer || v.IsNil() {
			source = v
			break
		}
		if seen[current] {
			return nil, fmt.Errorf("pointer cycle in mutation value")
		}
		seen[current] = true
		current = v.Elem().Interface()
	}

	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var scalar any
	if err := decoder.Decode(&scalar); err != nil {
		return nil, err
	}
	switch v := scalar.(type) {
	case string:
		return &api.Value{Val: &api.Value_StrVal{StrVal: v}}, nil
	case bool:
		return &api.Value{Val: &api.Value_BoolVal{BoolVal: v}}, nil
	case json.Number:
		// JSON can spell a finite float as an integer outside the int64 range.
		if source.CanFloat() {
			return &api.Value{Val: &api.Value_DoubleVal{DoubleVal: source.Float()}}, nil
		}
		if strings.ContainsAny(v.String(), ".eE") {
			f, err := v.Float64()
			return &api.Value{Val: &api.Value_DoubleVal{DoubleVal: f}}, err
		}
		i, err := v.Int64()
		return &api.Value{Val: &api.Value_IntVal{IntVal: i}}, err
	default:
		return nil, fmt.Errorf("expected a non-null scalar")
	}
}

// Delete unlinks the named targets. Without targets it clears the predicate.
func (p *Mutation) Delete(predicate string, targetUIDs ...string) *Mutation {
	if p.del == nil {
		p.del = make(map[string][]mutationTarget)
	}
	if len(targetUIDs) == 0 {
		p.del[predicate] = nil
		return p
	}
	targets, exists := p.del[predicate]
	for _, uid := range targetUIDs {
		if _, err := dql.ParseUid(uid); err != nil {
			p.err = fmt.Errorf("invalid target UID %q: %w", uid, err)
			return p
		}
		if !exists || targets != nil {
			targets = append(targets, mutationTarget{UID: uid})
		}
	}
	p.del[predicate] = targets
	return p
}

// ApplyTo sends all changes for these UIDs in one request.
func (p *Mutation) ApplyTo(uids ...string) error {
	if p.err != nil {
		return p.err
	}
	if len(uids) == 0 {
		return fmt.Errorf("missing source UIDs")
	}
	if len(p.set)+len(p.del) == 0 {
		return fmt.Errorf("empty mutation")
	}
	for _, uid := range uids {
		if _, err := dql.ParseUid(uid); err != nil {
			return fmt.Errorf("invalid source UID %q: %w", uid, err)
		}
	}
	for pred := range p.set {
		if !validMutationPredicate(pred) {
			return fmt.Errorf("invalid predicate %q", pred)
		}
		if _, ok := p.del[pred]; ok {
			return fmt.Errorf("cannot set and delete %q", pred)
		}
	}
	for pred := range p.del {
		if !validMutationPredicate(pred) {
			return fmt.Errorf("invalid predicate %q", pred)
		}
	}
	if p.send == nil {
		return fmt.Errorf("mutation requires a client or transaction")
	}
	mu := &api.Mutation{Set: make([]*api.NQuad, 0, len(uids)*len(p.set))}
	var deletes []map[string]any
	for _, uid := range uids {
		for pred, value := range p.set {
			mu.Set = append(mu.Set, &api.NQuad{Subject: uid, Predicate: pred, ObjectValue: value})
		}
		// A delete containing only a UID would remove the entire node.
		if len(p.del) > 0 {
			node := map[string]any{"uid": uid}
			for pred, targets := range p.del {
				node[pred] = targets
			}
			deletes = append(deletes, node)
		}
	}
	if len(deletes) > 0 {
		data, err := json.Marshal(deletes)
		if err != nil {
			return err
		}
		mu.DeleteJson = data
	}
	err := p.send(mu)
	if unique := parseUniqueError(err); unique != nil {
		return unique
	}
	return err
}

func validMutationPredicate(pred string) bool {
	if len(pred) >= math.MaxUint16 || !isValidPredicateName(pred) || pred == "uid" || pred == "namespace" || pred == x.Star {
		return false
	}
	_, locked := x.ReservedPredicateValueLock(pred)
	return !locked && !x.IsOtherReservedPredicate(pred)
}
