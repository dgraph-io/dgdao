/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"testing"

	"github.com/dgraph-io/dgdao"
	"github.com/dgraph-io/dgdao/dgtest"
	"github.com/go-playground/validator/v10"
)

// defaultedEntity carries a validate:"required" field that callers leave
// zero. ApplyDefaults stamps it only when it is still zero, so a write
// succeeds only if dgdao invokes ApplyDefaults before validateStruct: this
// is the ordering the Defaulter interface promises.
type defaultedEntity struct {
	UID   string   `json:"uid,omitempty"`
	DType []string `json:"dgraph.type,omitempty"`
	Key   string   `json:"key,omitempty" dgraph:"index=hash upsert unique"`
	Name  string   `json:"name,omitempty" validate:"required"`
}

func (e *defaultedEntity) ApplyDefaults(_ context.Context) error {
	if e.Name == "" {
		e.Name = "default-name"
	}
	return nil
}

func newDefaulterClient(t *testing.T) dgdao.Client {
	t.Helper()
	conn, err := dgdao.NewClient(dgtest.URI(t), dgdao.WithAutoSchema(true), dgdao.WithValidator(validator.New()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(conn.Close)
	return conn
}

func TestDefaulterAppliesBeforeValidateOnMutateWithoutUID(t *testing.T) {
	conn := newDefaulterClient(t)
	ctx := context.Background()

	obj := &defaultedEntity{Key: "insert-1"}
	if err := conn.Mutate(ctx, obj); err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if obj.Name != "default-name" {
		t.Fatalf("want Name defaulted to %q, got %q", "default-name", obj.Name)
	}
}

func TestDefaulterAppliesBeforeValidateOnUpsert(t *testing.T) {
	conn := newDefaulterClient(t)
	ctx := context.Background()

	obj := &defaultedEntity{Key: "upsert-1"}
	if err := conn.Upsert(ctx, obj, "key"); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if obj.Name != "default-name" {
		t.Fatalf("want Name defaulted to %q, got %q", "default-name", obj.Name)
	}
}

func TestDefaulterAppliesBeforeValidateOnGetOrInsert(t *testing.T) {
	conn := newDefaulterClient(t)
	ctx := context.Background()

	obj := &defaultedEntity{Key: "loadorstore-1"}
	loaded, err := conn.GetOrInsert(ctx, obj, "key")
	if err != nil {
		t.Fatalf("GetOrInsert: %v", err)
	}
	if loaded {
		t.Fatal("want loaded=false (newly created)")
	}
	if obj.Name != "default-name" {
		t.Fatalf("want Name defaulted to %q, got %q", "default-name", obj.Name)
	}
}

func TestDefaulterAppliesBeforeValidateOnMutateWithUID(t *testing.T) {
	conn := newDefaulterClient(t)
	ctx := context.Background()

	obj := &defaultedEntity{Key: "update-1"}
	if err := conn.Mutate(ctx, obj); err != nil {
		t.Fatalf("Mutate: %v", err)
	}

	// Simulate a caller that clears the required field before updating;
	// ApplyDefaults must re-stamp it before validateStruct runs, just as it
	// did on creation.
	obj.Name = ""
	if err := conn.Mutate(ctx, obj); err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if obj.Name != "default-name" {
		t.Fatalf("want Name defaulted to %q, got %q", "default-name", obj.Name)
	}
}

func TestDefaulterAppliesToEachSliceElementOnMutateWithoutUID(t *testing.T) {
	conn := newDefaulterClient(t)
	ctx := context.Background()

	entities := []*defaultedEntity{
		{Key: "slice-insert-1"},
		{Key: "slice-insert-2"},
	}
	if err := conn.Mutate(ctx, entities); err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	for i, e := range entities {
		if e.Name != "default-name" {
			t.Fatalf("entity %d: want Name defaulted to %q, got %q", i, "default-name", e.Name)
		}
	}
}

type plainDefaulterEntity struct {
	UID   string   `json:"uid,omitempty"`
	DType []string `json:"dgraph.type,omitempty"`
	Name  string   `json:"name,omitempty"`
}

func TestDefaulterNoopWhenNotImplemented(t *testing.T) {
	conn := newDefaulterClient(t)
	ctx := context.Background()

	obj := &plainDefaulterEntity{Name: "unchanged"}
	if err := conn.Mutate(ctx, obj); err != nil {
		t.Fatalf("Mutate: %v", err)
	}
	if obj.Name != "unchanged" {
		t.Fatalf("want Name unchanged, got %q", obj.Name)
	}
}

func TestRecordWritesRejectInvalidInputBeforeHooks(t *testing.T) {
	db := newDefaulterClient(t)
	ctx := t.Context()
	tx := db.NewTxn(ctx)
	defer tx.Discard()
	first := &defaultedEntity{Key: "first"}
	for _, obj := range []any{nil, (*defaultedEntity)(nil), []*defaultedEntity{first, nil}} {
		for _, err := range []error{db.Mutate(ctx, obj), db.Upsert(ctx, obj), tx.Mutate(obj), tx.Upsert(obj)} {
			if err == nil {
				t.Errorf("accepted invalid input of type %T", obj)
			}
		}
	}
	if first.Name != "" {
		t.Fatal("applied defaults before checking the whole batch")
	}
}
