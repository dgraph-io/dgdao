/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"testing"

	dg "github.com/dgraph-io/dgdao"
	"github.com/dgraph-io/dgdao/dgtest"
	"github.com/dgraph-io/dgdao/typed"
	"github.com/dgraph-io/dgo/v250"
	"github.com/dolan-in/dgman/v2"
	"github.com/go-logr/stdr"
	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/require"
)

// txnDoc is a node with a unique/upsert scalar, a plain scalar, and a self edge,
// exercising every Txn write and delete method.
type txnDoc struct {
	UID     string    `json:"uid,omitempty"`
	Name    string    `json:"name,omitempty" dgraph:"index=exact upsert unique"`
	Note    string    `json:"note,omitempty" dgraph:"index=term"`
	Related []*txnDoc `json:"related,omitempty"`
	DType   []string  `json:"dgraph.type,omitempty"`
}

// txnUser carries a validate:"required" scalar so validation can be exercised
// inside a transaction. Name is also the upsert key.
type txnUser struct {
	UID   string   `json:"uid,omitempty"`
	Name  string   `json:"name,omitempty" dgraph:"index=exact upsert unique" validate:"required"`
	Email string   `json:"email,omitempty" dgraph:"index=exact"`
	DType []string `json:"dgraph.type,omitempty"`
}

// newValidatorClient also enables validation for transactional writes.
func newValidatorClient(t *testing.T, uri string, v dg.StructValidator) (dg.Client, func()) {
	logger := stdr.NewWithOptions(log.New(os.Stdout, "", log.LstdFlags), stdr.Options{LogCaller: stdr.All}).WithName("dg")
	stdr.SetVerbosity(0)

	client, err := dg.NewClient(uri, dg.WithAutoSchema(true), dg.WithLogger(logger), dg.WithValidator(v))
	require.NoError(t, err)

	cleanup := func() {
		client.Close()
		dg.Shutdown()
	}
	return client, cleanup
}

// Test case 1: validation fires inside the transaction. An Upsert of a struct
// missing a validate:"required" field returns an error naming the field, no UID
// is assigned, and committing lands nothing.
func TestTxn_ValidationFires(t *testing.T) {
	for _, tc := range testURICases(t) {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := newValidatorClient(t, tc.uri, validator.New())
			defer cleanup()

			ctx := context.Background()

			// Establish schema and a baseline node so "landed nothing" is
			// verifiable as a stable count.
			valid := &txnUser{Name: "Valid User", Email: "valid@example.com"}
			require.NoError(t, client.Mutate(ctx, valid))

			txn := client.NewTxn(ctx)
			defer txn.Discard()
			sc := client.InTxn(txn)

			invalid := &txnUser{Email: "no-name@example.com"} // Name is required.
			err := sc.Upsert(invalid)
			require.Error(t, err, "Upsert of an invalid struct should fail validation")
			require.Contains(t, err.Error(), "Name", "validation error should name the failed field")
			require.Empty(t, invalid.UID, "no UID should be assigned when validation blocks the write")

			// Commit was never a valid step for the failed write; committing now
			// must not resurrect it.
			require.NoError(t, txn.Commit())

			var users []txnUser
			require.NoError(t, client.Query(ctx, txnUser{}).Nodes(&users))
			require.Len(t, users, 1, "only the baseline node should exist; the invalid write must not land")
		})
	}
}

// Test case 2: several mutations commit atomically as one transaction, and an
// operation that errors before Commit lands nothing.
func TestTxn_MultiOpCommit(t *testing.T) {
	for _, tc := range testURICases(t) {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			ctx := context.Background()

			// Set up via single-shot writes: a "main" node with a related edge,
			// plus a "victim" node to delete.
			main := &txnDoc{Name: "main", Note: "keep", Related: []*txnDoc{{Name: "friend"}}}
			require.NoError(t, client.Mutate(ctx, main))
			require.NotEmpty(t, main.UID)
			require.NotEmpty(t, main.Related[0].UID, "related node should get a UID")

			victim := &txnDoc{Name: "victim", Note: "delete me"}
			require.NoError(t, client.Mutate(ctx, victim))
			require.NotEmpty(t, victim.UID)

			// One transaction: drop main's edge, delete the victim node, add a
			// new node, then commit all three together.
			txn := client.NewTxn(ctx)
			defer txn.Discard()
			sc := client.InTxn(txn)
			require.NoError(t, txn.DeleteEdge(main.UID, "related"))
			require.NoError(t, txn.DeleteNode(victim.UID))
			upserted := &txnDoc{Name: "upserted", Note: "new"}
			require.NoError(t, sc.Upsert(upserted))
			require.NoError(t, txn.Commit())

			// main kept its scalars but lost the edge.
			var gotMain txnDoc
			require.NoError(t, client.Get(ctx, &gotMain, main.UID))
			require.Equal(t, "main", gotMain.Name)
			require.Empty(t, gotMain.Related, "the related edge should be gone")

			// victim is gone.
			var victims []txnDoc
			require.NoError(t, client.Query(ctx, txnDoc{}).Filter(`eq(name, "victim")`).Nodes(&victims))
			require.Empty(t, victims, "victim node should be deleted")

			// the upserted node landed.
			var ups []txnDoc
			require.NoError(t, client.Query(ctx, txnDoc{}).Filter(`eq(name, "upserted")`).Nodes(&ups))
			require.Len(t, ups, 1, "the upserted node should exist after commit")

			// Sibling: an operation that errors before Commit lands nothing.
			// Inserting a duplicate of the unique "name" predicate is rejected by
			// the unique check before any mutation is applied, so the store is
			// unchanged after Discard. This holds against both the embedded engine
			// and a real cluster. (The embedded engine commits each successful
			// mutation immediately — engine.go applies and commits per mutation —
			// so rollback of already-staged *valid* writes is only observable
			// against a real Dgraph cluster via the dgraph:// job.)
			var before []txnDoc
			require.NoError(t, client.Query(ctx, txnDoc{}).Nodes(&before))

			txn2 := client.NewTxn(ctx)
			sc2 := client.InTxn(txn2)
			require.Error(t, sc2.Mutate(&txnDoc{Name: "upserted", Note: "dupe"}),
				"duplicate unique name is rejected before commit")
			txn2.Discard()

			var after []txnDoc
			require.NoError(t, client.Query(ctx, txnDoc{}).Nodes(&after))
			require.Len(t, after, len(before), "discarded transaction must not change the store")
		})
	}
}

// Test case 3: a duplicate insert of a unique predicate inside the transaction
// returns a typed *UniqueError, not a raw Dgraph error string.
func TestTxn_UniqueErrorTranslation(t *testing.T) {
	for _, tc := range testURICases(t) {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			ctx := context.Background()

			first := &txnDoc{Name: "dup", Note: "first"}
			require.NoError(t, client.Mutate(ctx, first))

			txn := client.NewTxn(ctx)
			defer txn.Discard()
			sc := client.InTxn(txn)

			dupe := &txnDoc{Name: "dup", Note: "second"}
			err := sc.Mutate(dupe)
			require.Error(t, err, "a duplicate unique value should fail")

			var uniqueErr *dg.UniqueError
			require.True(t, errors.As(err, &uniqueErr), "error should be a typed *UniqueError, got %v", err)
			require.Equal(t, "name", uniqueErr.Field, "the violated predicate should be reported")
		})
	}
}

// Test case 4: DeleteEdgeScalar clears a scalar predicate's value inside the
// transaction; after commit has(predicate) is false and the value is gone while
// the node itself survives.
func TestTxn_DeleteEdgeScalar(t *testing.T) {
	for _, tc := range testURICases(t) {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			ctx := context.Background()

			doc := &txnDoc{Name: "with-note", Note: "delete this note"}
			require.NoError(t, client.Mutate(ctx, doc))
			require.NotEmpty(t, doc.UID)

			txn := client.NewTxn(ctx)
			defer txn.Discard()
			require.NoError(t, txn.DeleteEdge(doc.UID, "note"))
			require.NoError(t, txn.Commit())

			// The node survives; only the note value is gone.
			var got txnDoc
			require.NoError(t, client.Get(ctx, &got, doc.UID))
			require.Equal(t, "with-note", got.Name, "node should still exist")
			require.Empty(t, got.Note, "note value should be gone")

			// has(note) is false: no node carries the predicate anymore.
			raw, err := client.QueryRaw(ctx, `{ q(func: has(note)) { uid } }`, nil)
			require.NoError(t, err)
			require.NotContains(t, string(raw), doc.UID, "no node should have the note predicate")
		})
	}
}

func TestTxnContext(t *testing.T) {
	client, cleanup := CreateTestClient(t, dgtest.URI(t))
	defer cleanup()
	ctx, cancel := context.WithCancel(t.Context())
	tx := client.NewTxn(ctx)
	defer tx.Discard()
	cancel()
	require.ErrorIs(t, tx.Mutate(&txnDoc{Name: "one"}), context.Canceled)
	require.ErrorIs(t, tx.Upsert(&txnDoc{Name: "two"}, "name"), context.Canceled)
	require.ErrorIs(t, tx.Commit(), context.Canceled)
}

func TestTxnCommitConflict(t *testing.T) {
	uri := dgtest.ServerURI(t)
	if uri == "" {
		t.Skip("commit conflicts require a Dgraph server")
	}
	db, cleanup := CreateTestClient(t, uri)
	defer cleanup()
	ctx := t.Context()
	doc := &txnDoc{Name: "one", Note: "initial"}
	require.NoError(t, db.Mutate(ctx, doc))
	tx := db.NewTxn(ctx)
	defer tx.Discard()
	require.NoError(t, tx.Mutation().Set("note", "staged").ApplyTo(doc.UID))
	require.NoError(t, db.Mutation(ctx).Set("note", "committed").ApplyTo(doc.UID))
	require.ErrorIs(t, tx.Commit(), dgo.ErrAborted)
	var got txnDoc
	require.NoError(t, db.Get(ctx, &got, doc.UID))
	require.Equal(t, "committed", got.Note)
}

func TestTxnRollback(t *testing.T) {
	uri := dgtest.ServerURI(t)
	if uri == "" {
		t.Skip("rollback requires Dgraph server")
	}
	db, cleanup := CreateTestClient(t, uri)
	defer cleanup()
	ctx := t.Context()
	a, b := &txnDoc{Name: "first", Note: "old"}, &txnUser{Name: "second", Email: "old"}
	require.NoError(t, db.Mutate(ctx, a))
	require.NoError(t, db.Mutate(ctx, b))
	for _, commit := range []bool{false, true} {
		tx := db.NewTxn(ctx)
		defer tx.Discard()
		require.NoError(t, tx.Mutation().Set("note", "new").ApplyTo(a.UID))
		require.NoError(t, typed.NewClient[txnUser](db).InTxn(tx).Mutation().Set("email", "new").ApplyTo(b.UID))
		want := "old"
		if commit {
			require.NoError(t, tx.Commit())
			want = "new"
		} else {
			tx.Discard()
		}
		var doc txnDoc
		var user txnUser
		require.NoError(t, db.Get(ctx, &doc, a.UID))
		require.NoError(t, db.Get(ctx, &user, b.UID))
		require.Equal(t, want, doc.Note)
		require.Equal(t, want, user.Email)
	}
}

func TestBoundUpsertConflict(t *testing.T) {
	uri := dgtest.URI(t)
	db, cleanup := CreateTestClient(t, uri)
	defer cleanup()
	ctx := t.Context()
	a, b := &txnDoc{Name: "one", Note: "keep"}, &txnDoc{Name: "two"}
	require.NoError(t, db.Mutate(ctx, []*txnDoc{a, b}))
	match := &txnDoc{Name: b.Name}
	require.NoError(t, db.Upsert(ctx, match, "name"))
	require.Equal(t, b.UID, match.UID)
	tx := db.NewTxn(ctx)
	defer tx.Discard()
	require.NoError(t, tx.Mutate(&txnDoc{UID: a.UID, Note: "changed"}))
	var conflict *dg.UniqueError
	require.ErrorAs(t, tx.Upsert(&txnDoc{UID: a.UID, Name: b.Name}, "name"), &conflict)
	tx.Discard()
	var got txnDoc
	require.NoError(t, db.Get(ctx, &got, a.UID))
	require.Equal(t, a.Name, got.Name)
	if strings.HasPrefix(uri, "file://") {
		require.Equal(t, "changed", got.Note)
	} else {
		require.Equal(t, "keep", got.Note)
	}
}

func TestTxnDeleteQuery(t *testing.T) {
	uri := dgtest.URI(t)
	db, cleanup := CreateTestClient(t, uri)
	defer cleanup()
	ctx := t.Context()
	doc := &txnDoc{Name: "root", Related: []*txnDoc{{Name: "remove"}, {Name: "keep"}}}
	require.NoError(t, db.Mutate(ctx, doc))
	for _, tc := range []struct {
		cond            string
		commit, deleted bool
	}{
		{"@if(eq(len(target), 0))", true, false},
		{"@if(eq(len(target), 1))", false, false},
		{"@if(eq(len(target), 1))", true, true},
	} {
		tx := db.NewTxn(ctx)
		defer tx.Discard()
		var before txnDoc
		query := dgman.NewQueryBlock(tx.Query(&before).UID(doc.UID).Query(`{name related @filter(eq(name,"remove")) { target as uid name }}`))
		result, err := tx.DeleteQuery(query, &dgman.DeleteParams{Cond: tc.cond, Nodes: []dgman.DeleteNode{{UID: doc.UID, Edges: []dgman.DeleteEdge{{Pred: "related", UIDs: []string{"target"}}}}}})
		if strings.HasPrefix(uri, "file://") {
			require.ErrorContains(t, err, "requires a Dgraph server")
			_, err = tx.DeleteQuery(query, &dgman.DeleteParams{Nodes: []dgman.DeleteNode{{UID: doc.UID}}})
			require.ErrorContains(t, err, "requires a Dgraph server")
			tx.Discard()
		} else {
			require.NoError(t, err)
			require.NoError(t, result.Scan())
			require.Equal(t, doc.Name, before.Name)
			require.Len(t, before.Related, 1)
			require.Equal(t, "remove", before.Related[0].Name)
			if tc.commit {
				require.NoError(t, tx.Commit())
			} else {
				tx.Discard()
			}
		}
		var got txnDoc
		require.NoError(t, db.Get(ctx, &got, doc.UID))
		if tc.deleted && strings.HasPrefix(uri, "dgraph://") {
			require.Len(t, got.Related, 1)
			require.Equal(t, "keep", got.Related[0].Name)
			require.NoError(t, db.Get(ctx, &txnDoc{}, doc.Related[0].UID))
		} else {
			require.Len(t, got.Related, 2)
		}
	}
}
