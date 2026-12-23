/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/dgraph-io/dgdao"
	"github.com/dgraph-io/dgdao/dgtest"
	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestMutation(t *testing.T) {
	client, cleanup := CreateTestClient(t, dgtest.URI(t))
	defer cleanup()
	ctx := context.Background()
	e := &Enrollment{
		StudentID: "original",
		Grade:     "B",
		InCourse:  []*Course{{Name: "History"}, {Name: "Biology"}, {Name: "Physics"}},
	}
	require.NoError(t, client.Mutate(ctx, e))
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
	err := client.Mutation(ctx).Set("student_id", "invalid").Delete("grade").ApplyTo("")
	require.Error(t, err)
	require.JSONEq(t, before, read())
	err = client.Mutation(ctx).Set("student_id", "invalid").Delete("in_course", "").ApplyTo(e.UID)
	require.Error(t, err)
	require.JSONEq(t, before, read())

	err = client.Mutation(ctx).Set("student_id", "invalid").Delete("_STAR_ALL").ApplyTo(e.UID)
	require.Error(t, err)
	require.JSONEq(t, before, read())

	err = client.Mutation(ctx).Set("student_id", "updated").Delete("grade").
		Delete("in_course", remove).Delete("in_course", other).ApplyTo(e.UID)
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`{"node":[{"student_id":"updated","dgraph.type":["Enrollment"],
		"in_course":[{"uid":%q}]}]}`, keep), read())
}

func TestMutationInvalidPredicates(t *testing.T) {
	for _, pred := range []string{"dgraph.graphql.schema", strings.Repeat("a", 65535), strings.Repeat("a", 65536)} {
		require.ErrorContains(t, new(dgdao.Mutation).Set(pred, "x").ApplyTo("0x1"), "invalid predicate")
		require.ErrorContains(t, new(dgdao.Mutation).Delete(pred).ApplyTo("0x1"), "invalid predicate")
	}
}

func TestMutationValidation(t *testing.T) {
	client, cleanup := CreateTestClient(t, dgtest.URI(t))
	defer cleanup()
	ctx := t.Context()
	var cycle, a, b any
	cycle = &cycle
	a, b = &b, &a
	for _, value := range []any{cycle, a} {
		err := client.Mutation(ctx).Set("score", value).ApplyTo("0x1")
		require.ErrorContains(t, err, "pointer cycle")
	}
	for _, uids := range [][]string{nil, {""}, {"_:node"}} {
		require.Error(t, client.Mutation(ctx).Delete("name").ApplyTo(uids...))
	}
	for name, mutation := range map[string]*dgdao.Mutation{
		"zero value": (&dgdao.Mutation{}).Set("name", "X").Delete("role").Delete("friends", "0x2"),

		"empty mutation":    client.Mutation(ctx),
		"invalid predicate": client.Mutation(ctx).Delete("*"),
		"wildcard delete":   client.Mutation(ctx).Delete("_STAR_ALL"),
		"wildcard edge":     client.Mutation(ctx).Delete("_STAR_ALL", "0x2"),
		"wildcard set":      client.Mutation(ctx).Set("_STAR_ALL", "X"),
		"reserved key":      client.Mutation(ctx).Set("uid", "0x2"),
		"zero target":       client.Mutation(ctx).Delete("friends", "0x0"),
		"nested write":      client.Mutation(ctx).Set("friends", &Person{Name: "X"}),
		"null":              client.Mutation(ctx).Set("name", nil),
		"nil float pointer": client.Mutation(ctx).Set("score", (*float64)(nil)),
		"integer overflow":  client.Mutation(ctx).Set("number", uint64(1)<<63),
		"unencodable":       client.Mutation(ctx).Set("name", make(chan int)),
		"namespace":         client.Mutation(ctx).Delete("namespace"),
		"conflict":          client.Mutation(ctx).Set("name", "X").Delete("name"),
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, mutation.ApplyTo("0x1"))
		})
	}
}

func TestMutationConflict(t *testing.T) {
	client, cleanup := CreateTestClient(t, dgtest.URI(t))
	defer cleanup()
	ctx := context.Background()
	node := &TestEntity{Name: "first", Description: "keep"}
	require.NoError(t, client.Mutate(ctx, node))
	require.NoError(t, client.Mutate(ctx, &TestEntity{Name: "taken"}))

	check := func(name, description string) {
		t.Helper()
		var got TestEntity
		require.NoError(t, client.Get(ctx, &got, node.UID))
		require.Equal(t, name, got.Name)
		require.Equal(t, description, got.Description)
	}
	err := client.Mutation(ctx).Set("name", "taken").Delete("description").ApplyTo(node.UID)
	var conflict *dgdao.UniqueError
	require.ErrorAs(t, err, &conflict)
	check("first", "keep")

	require.NoError(t, client.Mutation(ctx).Set("name", "second").ApplyTo(node.UID))
	check("second", "keep")
	require.NoError(t, client.Mutation(ctx).Delete("description").ApplyTo(node.UID))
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

func TestMutationScalarValues(t *testing.T) {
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
	client, cleanup := CreateTestClient(t, dgtest.URI(t))
	defer cleanup()
	ctx := context.Background()
	node := &record{StudentID: "original", Grade: "B"}
	require.NoError(t, client.Mutate(ctx, node))

	const number int64 = 1<<53 + 1
	err := client.Mutation(ctx).Set("student_id", "[1 3]").Set("number", number).
		Set("score", 1e20).Set("score64", score(1e20)).Set("score32", score32(1e20)).
		Set("encoded", encodedScore(1e20)).Set("active", true).Delete("grade").ApplyTo(node.UID)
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
		require.NoError(t, client.Mutation(ctx).Set("score", tc.value).ApplyTo(node.UID))
		var updated record
		require.NoError(t, client.Get(ctx, &updated, node.UID))
		require.Equal(t, tc.want, updated.Score)
		require.Equal(t, number, updated.Number)
	}
}

func TestApplyToReusesChangesOnly(t *testing.T) {
	client, cleanup := CreateTestClient(t, dgtest.URI(t))
	defer cleanup()
	ctx := t.Context()
	a, b, control := &txnDoc{Name: "a", Note: "before"}, &txnDoc{Name: "b", Note: "before"}, &txnDoc{Name: "c", Note: "before"}
	require.NoError(t, client.Mutate(ctx, []*txnDoc{a, b, control}))
	m := client.Mutation(ctx).Set("note", "after")
	require.Error(t, m.ApplyTo(a.UID, "bad"))
	var got txnDoc
	require.NoError(t, client.Get(ctx, &got, a.UID))
	require.Equal(t, "before", got.Note)
	require.NoError(t, m.ApplyTo(a.UID, b.UID))
	require.NoError(t, m.Set("note", "").ApplyTo(control.UID))
	for _, uid := range []string{a.UID, b.UID} {
		var read txnDoc
		require.NoError(t, client.Get(ctx, &read, uid))
		require.Equal(t, "after", read.Note)
	}
	require.NoError(t, client.Query(ctx, &got).UID(control.UID).Filter("has(note)").Node())
	require.Empty(t, got.Note)
}

func TestMutationRequest(t *testing.T) {
	uri := dgtest.ServerURI(t)
	if uri == "" {
		t.Skip("gRPC request inspection requires a server")
	}
	var writes []*api.Request
	capture := func(ctx context.Context, method string, in, out any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if req, ok := in.(*api.Request); ok && len(req.Mutations) > 0 {
			writes = append(writes, req)
		}
		return next(ctx, method, in, out, cc, opts...)
	}
	db, err := dgdao.NewClient(uri, dgdao.WithAutoSchema(true), dgdao.WithGRPCDialOption(grpc.WithUnaryInterceptor(capture)))
	require.NoError(t, err)
	defer db.Close()
	ctx := t.Context()
	a := &txnDoc{Name: "a", Note: "removed", Related: []*txnDoc{{Name: "keep"}, {Name: "remove"}}}
	require.NoError(t, db.Mutate(ctx, a))
	b, control := &txnDoc{Name: "b", Note: "removed", Related: a.Related}, &txnDoc{Name: "control", Note: "unchanged", Related: a.Related}
	require.NoError(t, db.Mutate(ctx, []*txnDoc{b, control}))
	writes = nil
	m := db.Mutation(ctx).Set("note", "changed").Delete("related", a.Related[1].UID).Delete("nickname")
	require.Error(t, m.ApplyTo(a.UID, "_:bad"))
	require.Error(t, db.Mutation(ctx).Delete("related", "bad").ApplyTo(a.UID))
	require.Error(t, db.Mutation(ctx).ApplyTo(a.UID))
	require.Error(t, db.Mutation(ctx).Set("note", "x").Delete("note").ApplyTo(a.UID))
	for _, pred := range []string{"dgraph.graphql.schema", strings.Repeat("a", 65535), strings.Repeat("a", 65536)} {
		require.Error(t, db.Mutation(ctx).Set(pred, "x").ApplyTo(a.UID))
		require.Error(t, db.Mutation(ctx).Delete(pred).ApplyTo(a.UID))
	}
	require.Empty(t, writes)
	require.NoError(t, m.ApplyTo(a.UID, b.UID))
	require.Len(t, writes, 1)
	require.True(t, writes[0].CommitNow)
	require.Len(t, writes[0].Mutations, 1)
	require.Len(t, writes[0].Mutations[0].Set, 2)
	for _, uid := range []string{a.UID, b.UID} {
		var got txnDoc
		require.NoError(t, db.Get(ctx, &got, uid))
		require.Equal(t, "changed", got.Note)
		require.Len(t, got.Related, 1)
		require.Equal(t, "keep", got.Related[0].Name)
	}
	var got txnDoc
	require.NoError(t, db.Get(ctx, &got, control.UID))
	require.Equal(t, "unchanged", got.Note)
	require.Len(t, got.Related, 2)
	tx := db.NewTxn(ctx)
	defer tx.Discard()
	require.NoError(t, tx.Mutation().Delete("related").ApplyTo(a.UID, b.UID))
	require.Len(t, writes, 2)
	require.False(t, writes[1].CommitNow)
	require.Len(t, writes[1].Mutations, 1)
	require.NoError(t, tx.Commit())
	for _, uid := range []string{a.UID, b.UID} {
		var after txnDoc
		require.NoError(t, db.Get(ctx, &after, uid))
		require.Empty(t, after.Related)
	}
}
