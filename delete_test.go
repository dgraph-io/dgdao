/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClientDeleteNode(t *testing.T) {

	testCases := testURICases(t)

	createTestEntities := func() []*TestEntity {
		entities := []*TestEntity{}
		for i := range 10 {
			entities = append(entities, &TestEntity{
				Name:        fmt.Sprintf("Test Entity %d", i),
				Description: fmt.Sprintf("This is a test entity (%d) for DeleteNode", i),
				CreatedAt:   time.Now(),
			})
		}
		return entities
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			entities := createTestEntities()

			ctx := context.Background()
			err := client.Mutate(ctx, entities)
			require.NoError(t, err, "Mutate should succeed")
			require.NotEmpty(t, entities[0].UID, "UID should be assigned")

			// Get the UIDs of the first 5 entities
			uids := make([]string, 5)
			for i, entity := range entities[:5] {
				uids[i] = entity.UID
			}

			err = client.DeleteNode(ctx, uids...)
			require.NoError(t, err, "DeleteNode should succeed")

			var result []TestEntity
			err = client.Query(ctx, TestEntity{}).Nodes(&result)
			require.NoError(t, err, "Query should succeed")
			require.Len(t, result, 5, "Should have 5 entities remaining")
		})
	}
}

func TestDeleteEdgeAcrossNodes(t *testing.T) {
	testCases := testURICases(t)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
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
			err := client.Mutate(ctx, entities)
			require.NoError(t, err, "Mutate should succeed")
			for _, entity := range entities {
				require.NotEmpty(t, entity.UID, "UID should be assigned")
			}

			tx := client.NewTxn(ctx)
			defer tx.Discard()
			for _, entity := range entities {
				require.NoError(t, tx.DeleteEdge(entity.UID, "description"))
			}
			require.NoError(t, tx.Commit())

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
