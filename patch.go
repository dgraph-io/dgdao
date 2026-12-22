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
	"reflect"
	"strings"

	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/dgraph-io/dgraph/v25/dql"
	"github.com/dgraph-io/dgraph/v25/x"
)

// Patch collects predicate changes for one UID. Apply reports validation and mutation errors.
type Patch struct {
	uid string
	set map[string]*api.Value
	del map[string][]patchTarget
	err error
}

type patchTarget struct {
	UID string `json:"uid"`
}

// NewPatch starts a patch for uid. Use Dgraph predicate names from the existing schema.
// Patches bypass record defaults, validation hooks, and embedding generation.
func NewPatch(uid string) *Patch {
	return &Patch{uid: uid}
}

// Set assigns a non-null JSON scalar to predicate.
func (p *Patch) Set(predicate string, value any) *Patch {
	scalar, err := patchScalar(value)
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
func patchScalar(value any) (*api.Value, error) {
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
			return nil, fmt.Errorf("pointer cycle in patch value")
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

// DeletePredicate clears every value of predicate, including all targets of a UID predicate.
func (p *Patch) DeletePredicate(predicate string) *Patch {
	if p.del == nil {
		p.del = make(map[string][]patchTarget)
	}
	p.del[predicate] = nil
	return p
}

// DeleteEdge removes only the edge to targetUID. Repeat it to remove more edges.
func (p *Patch) DeleteEdge(predicate, targetUID string) *Patch {
	if _, err := dql.ParseUid(targetUID); err != nil {
		p.err = fmt.Errorf("invalid target UID %q: %w", targetUID, err)
		return p
	}
	if p.del == nil {
		p.del = make(map[string][]patchTarget)
	}
	targets, exists := p.del[predicate]
	if exists && targets == nil {
		return p
	}
	p.del[predicate] = append(targets, patchTarget{UID: targetUID})
	return p
}

// Apply commits all changes in one Dgraph mutation. Omitted predicates stay unchanged.
func (p *Patch) Apply(ctx context.Context, client Client) error {
	if _, err := dql.ParseUid(p.uid); err != nil {
		return fmt.Errorf("invalid source UID %q: %w", p.uid, err)
	}
	if p.err != nil {
		return p.err
	}
	if len(p.set)+len(p.del) == 0 {
		return fmt.Errorf("empty patch")
	}
	mu := &api.Mutation{CommitNow: true, Set: make([]*api.NQuad, 0, len(p.set))}
	for pred, value := range p.set {
		if !validPatchPredicate(pred) {
			return fmt.Errorf("invalid predicate %q", pred)
		}
		if _, ok := p.del[pred]; ok {
			return fmt.Errorf("cannot set and delete %q", pred)
		}
		mu.Set = append(mu.Set, &api.NQuad{Subject: p.uid, Predicate: pred, ObjectValue: value})
	}
	del, err := p.encodeDeletes()
	if err != nil {
		return err
	}
	mu.DeleteJson = del
	if client == nil {
		return fmt.Errorf("patch requires a client")
	}
	dg, release, err := client.DgraphClient()
	if err != nil {
		return err
	}
	defer release()
	_, err = dg.NewTxn().Mutate(ctx, mu)
	if unique := parseUniqueError(err); unique != nil {
		return unique
	}
	return err
}

func validPatchPredicate(pred string) bool {
	return isValidPredicateName(pred) && pred != "uid" && pred != "namespace" && pred != x.Star
}

func (p *Patch) encodeDeletes() ([]byte, error) {
	// A delete containing only a UID would remove the entire node.
	if len(p.del) == 0 {
		return nil, nil
	}
	node := map[string]any{"uid": p.uid}
	for pred, value := range p.del {
		if !validPatchPredicate(pred) {
			return nil, fmt.Errorf("invalid predicate %q", pred)
		}
		node[pred] = value
	}
	return json.Marshal(node)
}
