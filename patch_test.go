/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/dgraph-io/dgdao"
	"github.com/stretchr/testify/require"
)

func TestPatch(t *testing.T) {
	client, cleanup := CreateTestClient(t, "file://"+GetTempDir(t))
	defer cleanup()
	ctx := context.Background()
	e := &Enrollment{
		StudentID: "original",
		Grade:     "B",
		InCourse:  []*Course{{Name: "History"}, {Name: "Biology"}, {Name: "Physics"}},
	}
	require.NoError(t, client.Insert(ctx, e))
	keep, remove, other := e.InCourse[0].UID, e.InCourse[1].UID, e.InCourse[2].UID
	read := func() string {
		t.Helper()
		q := fmt.Sprintf("{ node(func: uid(%s)) { student_id grade dgraph.type in_course { uid } } }", e.UID)
		data, err := client.QueryRaw(ctx, q, nil)
		require.NoError(t, err)
		return string(data)
	}

	before := read()
	require.Contains(t, before, `"grade":"B"`)
	require.Contains(t, before, remove)
	require.Contains(t, before, other)
	err := dgdao.NewPatch("").Set("student_id", "invalid").DeletePredicate("grade").Apply(ctx, client)
	require.Error(t, err)
	require.JSONEq(t, before, read())
	err = dgdao.NewPatch(e.UID).Set("student_id", "invalid").DeleteEdge("in_course", "").Apply(ctx, client)
	require.Error(t, err)
	require.JSONEq(t, before, read())

	err = dgdao.NewPatch(e.UID).Set("student_id", "invalid").DeletePredicate("_STAR_ALL").Apply(ctx, client)
	require.Error(t, err)
	require.JSONEq(t, before, read())

	err = dgdao.NewPatch(e.UID).Set("student_id", "updated").DeletePredicate("grade").
		DeleteEdge("in_course", remove).DeleteEdge("in_course", other).Apply(ctx, client)
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`{"node":[{"student_id":"updated","dgraph.type":["Enrollment"],
		"in_course":[{"uid":%q}]}]}`, keep), read())
}

func TestPatchValidation(t *testing.T) {
	// Any attempt to acquire a connection through this client panics.
	client := struct{ dgdao.Client }{}
	var cycle, a, b any
	cycle = &cycle
	a, b = &b, &a
	for _, value := range []any{cycle, a} {
		err := dgdao.NewPatch("0x1").Set("score", value).Apply(context.Background(), client)
		require.ErrorContains(t, err, "pointer cycle")
	}
	for name, patch := range map[string]*dgdao.Patch{
		"zero value":        (&dgdao.Patch{}).Set("name", "X").DeletePredicate("role").DeleteEdge("friends", "0x2"),
		"missing uid":       dgdao.NewPatch("").Set("name", "X"),
		"blank node":        dgdao.NewPatch("_:node").DeletePredicate("name"),
		"empty patch":       dgdao.NewPatch("0x1"),
		"invalid predicate": dgdao.NewPatch("0x1").DeletePredicate("*"),
		"wildcard delete":   dgdao.NewPatch("0x1").DeletePredicate("_STAR_ALL"),
		"wildcard edge":     dgdao.NewPatch("0x1").DeleteEdge("_STAR_ALL", "0x2"),
		"wildcard set":      dgdao.NewPatch("0x1").Set("_STAR_ALL", "X"),
		"reserved key":      dgdao.NewPatch("0x1").Set("uid", "0x2"),
		"zero target":       dgdao.NewPatch("0x1").DeleteEdge("friends", "0x0"),
		"nested write":      dgdao.NewPatch("0x1").Set("friends", &Person{Name: "X"}),
		"null":              dgdao.NewPatch("0x1").Set("name", nil),
		"nil float pointer": dgdao.NewPatch("0x1").Set("score", (*float64)(nil)),
		"integer overflow":  dgdao.NewPatch("0x1").Set("number", uint64(1)<<63),
		"unencodable":       dgdao.NewPatch("0x1").Set("name", make(chan int)),
		"namespace":         dgdao.NewPatch("0x1").DeletePredicate("namespace"),
		"conflict":          dgdao.NewPatch("0x1").Set("name", "X").DeletePredicate("name"),
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, patch.Apply(context.Background(), client))
		})
	}
}

func TestPatchMutationError(t *testing.T) {
	client, cleanup := CreateTestClient(t, "file://"+GetTempDir(t))
	defer cleanup()
	ctx := context.Background()
	node := &TestEntity{Name: "first", Description: "keep"}
	require.NoError(t, client.Insert(ctx, node))
	require.NoError(t, client.Insert(ctx, &TestEntity{Name: "taken"}))

	check := func(name, description string) {
		t.Helper()
		var got TestEntity
		require.NoError(t, client.Get(ctx, &got, node.UID))
		require.Equal(t, name, got.Name)
		require.Equal(t, description, got.Description)
	}
	err := dgdao.NewPatch(node.UID).Set("name", "taken").DeletePredicate("description").Apply(ctx, client)
	var conflict *dgdao.UniqueError
	require.ErrorAs(t, err, &conflict)
	check("first", "keep")

	require.NoError(t, dgdao.NewPatch(node.UID).Set("name", "second").Apply(ctx, client))
	check("second", "keep")
	require.NoError(t, dgdao.NewPatch(node.UID).DeletePredicate("description").Apply(ctx, client))
	check("second", "")
}

type encodedScore float64

func (encodedScore) MarshalJSON() ([]byte, error) {
	return []byte("7.5"), nil
}

type pointerScore float64

func (*pointerScore) MarshalJSON() ([]byte, error) {
	return []byte("8.5"), nil
}

func TestPatchScalarValues(t *testing.T) {
	type score float64
	type score32 float32
	type record struct {
		UID       string   `json:"uid,omitempty"`
		DType     []string `json:"dgraph.type,omitempty"`
		StudentID string   `json:"student_id,omitempty"`
		Number    int64    `json:"number,omitempty"`
		Score     float64  `json:"score,omitempty"`
		Score64   float64  `json:"score64,omitempty"`
		Score32   float64  `json:"score32,omitempty"`
		Encoded   float64  `json:"encoded,omitempty"`
		Active    bool     `json:"active,omitempty"`
		Grade     string   `json:"grade,omitempty"`
	}
	client, cleanup := CreateTestClient(t, "file://"+GetTempDir(t))
	defer cleanup()
	ctx := context.Background()
	node := &record{StudentID: "original", Grade: "B"}
	require.NoError(t, client.Insert(ctx, node))

	const number int64 = 1<<53 + 1
	err := dgdao.NewPatch(node.UID).Set("student_id", "[1 3]").Set("number", number).
		Set("score", 1e20).Set("score64", score(1e20)).Set("score32", score32(1e20)).
		Set("encoded", encodedScore(1e20)).Set("active", true).DeletePredicate("grade").Apply(ctx, client)
	require.NoError(t, err)

	var got record
	require.NoError(t, client.Get(ctx, &got, node.UID))
	require.Equal(t, number, got.Number)
	require.Equal(t, "[1 3]", got.StudentID)
	require.Equal(t, 1e20, got.Score)
	require.Equal(t, 1e20, got.Score64)
	require.Equal(t, float64(float32(1e20)), got.Score32)
	require.Equal(t, 7.5, got.Encoded)
	require.True(t, got.Active)
	require.Empty(t, got.Grade)

	plain := 1e20
	named := score(-1e20)
	short := score32(1e20)
	ptr := &named
	var wrapped any = &ptr
	custom := pointerScore(1e20)
	customPtr := &custom
	for _, tc := range []struct {
		value any
		want  float64
	}{
		{&customPtr, 8.5},
		{&plain, plain},
		{&wrapped, float64(named)},
		{&short, float64(short)},
	} {
		require.NoError(t, dgdao.NewPatch(node.UID).Set("score", tc.value).Apply(ctx, client))
		var updated record
		require.NoError(t, client.Get(ctx, &updated, node.UID))
		require.Equal(t, tc.want, updated.Score)
		require.Equal(t, number, updated.Number)
	}
}
