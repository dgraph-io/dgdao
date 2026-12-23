/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDropData(t *testing.T) {

	testCases := testURICases(t)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			entity := TestEntity{
				Name:        "Test Entity",
				Description: "This is a test entity for the Mutate method",
				CreatedAt:   time.Now(),
			}

			ctx := context.Background()
			err := client.Mutate(ctx, &entity)
			require.NoError(t, err, "Mutate should succeed")
			require.NotEmpty(t, entity.UID, "UID should be assigned")

			uid := entity.UID
			err = client.Get(ctx, &entity, uid)
			require.NoError(t, err, "Get should succeed")
			require.Equal(t, entity.Name, "Test Entity", "Name should match")
			require.Equal(t, entity.Description, "This is a test entity for the Mutate method", "Description should match")

			err = client.DropData(ctx)
			require.NoError(t, err, "DropData should succeed")

			err = client.Get(ctx, &entity, uid)
			require.Error(t, err, "Get should fail after DropData")

			schema, err := client.GetSchema(ctx)
			require.NoError(t, err, "GetSchema should succeed")
			require.Contains(t, schema, "type TestEntity")
		})
	}
}

func TestDropAll(t *testing.T) {

	testCases := testURICases(t)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			entity := TestEntity{
				Name:        "Test Entity",
				Description: "This is a test entity for the Mutate method",
				CreatedAt:   time.Now(),
			}

			ctx := context.Background()
			err := client.Mutate(ctx, &entity)
			require.NoError(t, err, "Mutate should succeed")
			require.NotEmpty(t, entity.UID, "UID should be assigned")

			uid := entity.UID
			err = client.Get(ctx, &entity, uid)
			require.NoError(t, err, "Get should succeed")
			require.Equal(t, entity.Name, "Test Entity", "Name should match")
			require.Equal(t, entity.Description, "This is a test entity for the Mutate method", "Description should match")

			err = client.DropAll(ctx)
			require.NoError(t, err, "DropAll should succeed")

			err = client.Get(ctx, &entity, uid)
			require.Error(t, err, "Get should fail after DropAll")

			schema, err := client.GetSchema(ctx)
			require.NoError(t, err, "GetSchema should succeed")
			require.NotContains(t, schema, "type TestEntity")
		})
	}
}

type Struct1 struct {
	UID   string   `json:"uid,omitempty"`
	Name  string   `json:"name,omitempty" dgraph:"index=term"`
	DType []string `json:"dgraph.type,omitempty"`
}

type Struct2 struct {
	UID   string   `json:"uid,omitempty"`
	Name  string   `json:"name,omitempty" dgraph:"index=term"`
	DType []string `json:"dgraph.type,omitempty"`
}

type Struct3 struct {
	UID   string   `json:"uid,omitempty"`
	Name  string   `json:"name,omitempty" dgraph:"index=term"`
	DType []string `json:"dgraph.type,omitempty"`

	Struct1 *Struct1 `json:"struct1,omitempty"`
	Struct2 *Struct2 `json:"struct2,omitempty"`
}

func TestCreateSchema(t *testing.T) {
	testCases := testURICases(t)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, cleanup := CreateTestClient(t, tc.uri)
			defer cleanup()

			err := client.UpdateSchema(context.Background(), &Struct1{}, &Struct2{})
			require.NoError(t, err, "UpdateSchema should succeed")

			schema, err := client.GetSchema(context.Background())
			require.NoError(t, err, "GetSchema should succeed")
			require.Contains(t, schema, "type Struct1")
			require.Contains(t, schema, "type Struct2")

			err = client.DropAll(context.Background())
			require.NoError(t, err, "DropAll should succeed")

			// Test updating schema with nested types
			err = client.UpdateSchema(context.Background(), &Struct3{})
			require.NoError(t, err, "UpdateSchema should succeed")

			schema, err = client.GetSchema(context.Background())
			require.NoError(t, err, "GetSchema should succeed")
			require.Contains(t, schema, "type Struct1")
			require.Contains(t, schema, "type Struct2")
			require.Contains(t, schema, "type Struct3")
		})
	}
}
