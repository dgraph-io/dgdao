/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/dgraph-io/dgraph/v25/posting"
	"github.com/dolan-in/dgman/v2"
	"github.com/stretchr/testify/require"
)

func TestClientDelete(t *testing.T) {

	testCases := []struct {
		name string
		uri  string
		skip bool
	}{
		{
			name: "DeleteWithFileURI",
			uri:  "file://" + GetTempDir(t),
		},
		{
			name: "DeleteWithDgraphURI",
			uri:  "dgraph://" + os.Getenv("DGDAO_TEST_ADDR"),
			skip: os.Getenv("DGDAO_TEST_ADDR") == "",
		},
	}

	createTestEntities := func() []*TestEntity {
		entities := []*TestEntity{}
		for i := range 10 {
			entities = append(entities, &TestEntity{
				Name:        fmt.Sprintf("Test Entity %d", i),
				Description: fmt.Sprintf("This is a test entity (%d) for the Update method", i),
				CreatedAt:   time.Now(),
			})
		}
		return entities
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip {
				t.Skipf("Skipping %s: DGDAO_TEST_ADDR not set", tc.name)
				return
			}

			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			entities := createTestEntities()

			ctx := context.Background()
			err := client.Insert(ctx, entities)
			require.NoError(t, err, "Insert should succeed")
			require.NotEmpty(t, entities[0].UID, "UID should be assigned")

			// Get the UIDs of the first 5 entities
			uids := make([]string, 5)
			for i, entity := range entities[:5] {
				uids[i] = entity.UID
			}

			err = client.Delete(ctx, uids)
			require.NoError(t, err, "Delete should succeed")

			var result []TestEntity
			err = client.Query(ctx, TestEntity{}).Nodes(&result)
			require.NoError(t, err, "Query should succeed")
			require.Len(t, result, 5, "Should have 5 entities remaining")
		})
	}
}

func TestDeletePredicate(t *testing.T) {
	testCases := []struct {
		name string
		uri  string
		skip bool
	}{
		{
			name: "DeletePredicateWithFileURI",
			uri:  "file://" + GetTempDir(t),
		},
		{
			name: "DeletePredicateWithDgraphURI",
			uri:  "dgraph://" + os.Getenv("DGDAO_TEST_ADDR"),
			skip: os.Getenv("DGDAO_TEST_ADDR") == "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip {
				t.Skipf("Skipping %s: DGDAO_TEST_ADDR not set", tc.name)
				return
			}

			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			// Create multiple entities to test predicate deletion across all nodes
			entities := []*TestEntity{
				{
					Name:        "Test Entity 1",
					Description: "This is test entity 1",
					CreatedAt:   time.Now(),
				},
				{
					Name:        "Test Entity 2",
					Description: "This is test entity 2",
					CreatedAt:   time.Now(),
				},
				{
					Name:        "Test Entity 3",
					Description: "This is test entity 3",
					CreatedAt:   time.Now(),
				},
			}

			ctx := context.Background()
			err := client.Insert(ctx, entities)
			require.NoError(t, err, "Insert should succeed")
			for _, entity := range entities {
				require.NotEmpty(t, entity.UID, "UID should be assigned")
			}

			dgClient, cleanup, err := client.DgraphClient()
			require.NoError(t, err)
			defer cleanup()

			const pred = "description"

			// Delete the description predicate from all nodes that have it
			// First query to find all entities with the predicate
			queryEntities := `{
				entities(func: has(` + pred + `)) {
					uid
				}
			}`

			_, err = dgClient.NewTxn().Query(ctx, queryEntities)
			require.NoError(t, err, "Query should succeed")

			// Parse the response to extract UIDs (in a real scenario, you'd parse JSON)
			// For this test, we'll build delete mutations for all entities with the predicate
			// Build delete mutation for all entities
			var deleteMutations []string
			for _, entity := range entities {
				deleteMutations = append(deleteMutations, `<`+entity.UID+`> <`+pred+`> * .`)
			}

			// Combine all delete mutations into one
			deleteMutation := strings.Join(deleteMutations, "\n")

			req := &api.Request{
				Mutations: []*api.Mutation{
					{
						DelNquads: []byte(deleteMutation),
					},
				},
				CommitNow: true,
			}

			_, err = dgClient.NewTxn().Do(ctx, req)
			if err != nil {
				log.Fatalf("delete predicate data failed: %v", err)
			}

			// Verify all entities still exist but description predicate is gone
			for i, originalEntity := range entities {
				var updatedEntity TestEntity
				err = client.Get(ctx, &updatedEntity, originalEntity.UID)
				require.NoError(t, err, "Get should succeed for entity %d", i+1)
				require.Empty(t, updatedEntity.Description, "Description should be empty for entity %d", i+1)
				require.NotEmpty(t, updatedEntity.Name, "Name should still exist for entity %d", i+1)
				require.NotEmpty(t, updatedEntity.UID, "UID should still exist for entity %d", i+1)
			}
		})
	}
}

func TestDeleteQuery(t *testing.T) {
	for _, db := range txnURICases(t) {
		t.Run(db.name, func(t *testing.T) {
			if db.skip {
				t.Skip("DGDAO_TEST_ADDR not set")
			}
			client, cleanup := CreateTestClient(t, db.uri)
			defer cleanup()
			ctx := t.Context()
			for _, tc := range []struct {
				name, cond    string
				bound, unlink bool
			}{
				{"literal false", "@if(gt(len(target), 10))", false, false},
				{"bound false", "@if(gt(len(target), 10))", true, false},
				{"literal true", "@if(eq(len(target), 1))", false, true},
				{"bound true", "@if(eq(len(target), 1))", true, true},
				{"bound unconditional", "", true, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					a := &txnDoc{Name: tc.name + " A"}
					b := &txnDoc{Name: tc.name + " B"}
					film := &txnDoc{Name: tc.name, Related: []*txnDoc{a, b}}
					require.NoError(t, client.Insert(ctx, film))
					target := b.UID
					if tc.bound {
						target = "target"
					}
					raw, release, err := client.DgraphClient()
					require.NoError(t, err)
					defer release()
					tx := dgman.NewTxnContext(ctx, raw).SetCommitNow()
					var before txnDoc
					query := dgman.NewQueryBlock(dgman.NewQuery().Model(&before).UID(film.UID).
						Query(fmt.Sprintf(`{ uid related @filter(eq(name, %q)) { target as uid name } }`, b.Name)))
					result, err := tx.DeleteQuery(query, &dgman.DeleteParams{
						Cond: tc.cond,
						Nodes: []dgman.DeleteNode{{
							UID:   film.UID,
							Edges: []dgman.DeleteEdge{{Pred: "related", UIDs: []string{target}}},
						}},
					})
					require.NoError(t, err)
					require.NoError(t, result.Scan())
					require.Len(t, before.Related, 1)
					require.Equal(t, b.UID, before.Related[0].UID)

					for _, director := range film.Related {
						var got txnDoc
						require.NoError(t, client.Get(ctx, &got, director.UID))
						require.Equal(t, director.Name, got.Name)
					}
					var got txnDoc
					require.NoError(t, client.Get(ctx, &got, film.UID))
					links := make([]string, 0, len(got.Related))
					for _, director := range got.Related {
						links = append(links, director.UID)
					}
					want := []string{a.UID, b.UID}
					if tc.unlink {
						want = want[:1]
					}
					require.ElementsMatch(t, want, links)
				})
			}
		})
	}
}

func TestEmbeddedDeleteConditionRequiresQuery(t *testing.T) {
	client, cleanup := CreateTestClient(t, "file://"+GetTempDir(t))
	defer cleanup()
	ctx := t.Context()
	doc := &txnDoc{Name: "keep"}
	require.NoError(t, client.Insert(ctx, doc))
	raw, release, err := client.DgraphClient()
	require.NoError(t, err)
	defer release()
	for _, query := range []string{"", " \n"} {
		_, err := raw.NewTxn().Do(ctx, &api.Request{
			Query:     query,
			CommitNow: true,
			Mutations: []*api.Mutation{{
				Cond:      "@if(gt(len(target), 10))",
				DelNquads: []byte("<" + doc.UID + "> <name> * ."),
			}},
		})
		require.ErrorContains(t, err, "requires a query")
		var got txnDoc
		require.NoError(t, client.Get(ctx, &got, doc.UID))
		require.Equal(t, doc.Name, got.Name)
	}
}

func TestEmbeddedDeleteQueryAbort(t *testing.T) {
	client, cleanup := CreateTestClient(t, "file://"+GetTempDir(t))
	defer cleanup()
	ctx := t.Context()
	doc := &txnDoc{Name: "keep", Note: "scalar"}
	require.NoError(t, client.Insert(ctx, doc))
	raw, release, err := client.DgraphClient()
	require.NoError(t, err)
	defer release()
	query := dgman.NewQueryBlock(dgman.NewQuery().Model(doc).UID(doc.UID).Query(`{ target as uid }`))
	_, err = dgman.NewTxnContext(ctx, raw).SetCommitNow().DeleteQuery(query, &dgman.DeleteParams{
		Nodes: []dgman.DeleteNode{{
			UID:   doc.UID,
			Edges: []dgman.DeleteEdge{{Pred: "name"}, {Pred: "note", UIDs: []string{"target"}}},
		}},
	})
	require.ErrorContains(t, err, "of type scalar is uid")
	var got txnDoc
	require.NoError(t, client.Get(ctx, &got, doc.UID))
	require.Equal(t, doc.Name, got.Name)
	require.Equal(t, doc.Note, got.Note)
	require.Zero(t, posting.Oracle().NumPendingTxns())
}
