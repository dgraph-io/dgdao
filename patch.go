/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/dgraph-io/dgraph/v25/dql"
)

// Patch collects predicate changes for one UID. Apply reports validation and mutation errors.
type Patch struct {
	uid string
	set map[string]json.RawMessage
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
	data, err := json.Marshal(value)
	if err != nil {
		p.err = fmt.Errorf("marshal %q: %w", predicate, err)
	} else if data[0] == '{' || data[0] == '[' || string(data) == "null" {
		p.err = fmt.Errorf("expected a scalar value for %q", predicate)
	} else {
		if p.set == nil {
			p.set = make(map[string]json.RawMessage)
		}
		p.set[predicate] = data
	}
	return p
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
	for pred := range p.set {
		if _, ok := p.del[pred]; ok {
			return fmt.Errorf("cannot set and delete %q", pred)
		}
	}
	set, err := encodePatch(p.uid, p.set)
	if err != nil {
		return err
	}
	del, err := encodePatch(p.uid, p.del)
	if err != nil {
		return err
	}
	if client == nil {
		return fmt.Errorf("patch requires a client")
	}
	dg, release, err := client.DgraphClient()
	if err != nil {
		return err
	}
	defer release()
	_, err = dg.NewTxn().Mutate(ctx, &api.Mutation{SetJson: set, DeleteJson: del, CommitNow: true})
	if unique := parseUniqueError(err); unique != nil {
		return unique
	}
	return err
}

func encodePatch[T any](uid string, fields map[string]T) ([]byte, error) {
	// A delete containing only a UID would remove the entire node.
	if len(fields) == 0 {
		return nil, nil
	}
	node := map[string]any{"uid": uid}
	for pred, value := range fields {
		if !isValidPredicateName(pred) || pred == "uid" || pred == "namespace" {
			return nil, fmt.Errorf("invalid predicate %q", pred)
		}
		node[pred] = value
	}
	return json.Marshal(node)
}
