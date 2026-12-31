/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/dgdao"
	"github.com/dgraph-io/dgo/v250/protos/api"
	"github.com/stretchr/testify/require"
)

type readOnlyFilm struct {
	Title string   `json:"title,omitempty" dgraph:"index=exact upsert"`
	Code  string   `json:"code,omitempty" dgraph:"index=exact unique"`
	UID   string   `json:"uid,omitempty"`
	DType []string `json:"dgraph.type,omitempty"`
}

const readOnlyQuery = `{films(func: has(title)) {title}}`

// TestReadOnlyHelper is the body of the child processes that the tests below start.
func TestReadOnlyHelper(t *testing.T) {
	mode, dir := os.Getenv("DGDAO_READ_ONLY_HELPER"), os.Getenv("DGDAO_READ_ONLY_DIR")
	if mode == "" {
		t.Skip("runs only as a child process")
	}
	client, err := dgdao.NewClient("file://"+dir,
		dgdao.WithReadOnly(mode == "read"), dgdao.WithAutoSchema(mode == "crash"))
	require.NoError(t, err)
	if mode == "crash" {
		require.NoError(t, client.Mutate(context.Background(), &readOnlyFilm{Title: "Unsaved"}))
		os.Exit(0)
	}
	in := bufio.NewReader(os.Stdin)
	for {
		rows, err := client.QueryRaw(context.Background(), readOnlyQuery, nil)
		require.NoError(t, err)
		fmt.Printf("%s\n", rows)
		if _, err := in.ReadString('\n'); err != nil {
			break
		}
	}
	client.Close()
}

func helperCommand(mode, dir string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestReadOnlyHelper$")
	cmd.Env = append(os.Environ(), "DGDAO_READ_ONLY_HELPER="+mode, "DGDAO_READ_ONLY_DIR="+dir)
	return cmd
}

type helper struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Reader
}

func startHelper(t *testing.T, mode, dir string) *helper {
	t.Helper()
	cmd := helperCommand(mode, dir)
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return &helper{cmd: cmd, in: in, out: bufio.NewReader(out)}
}

func (h *helper) requireRows(t *testing.T) {
	t.Helper()
	line, err := h.out.ReadString('\n')
	require.NoError(t, err)
	require.JSONEq(t, `{"films":[{"title":"Saved"}]}`, line)
}

func (h *helper) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, h.in.Close())
	_, err := io.Copy(io.Discard, h.out)
	require.NoError(t, err)
	require.NoError(t, h.cmd.Wait())
}

func newReadOnlyDatabase(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Badger does not support read-only databases on Windows")
	}
	dir := t.TempDir()
	client, err := dgdao.NewClient("file://"+dir, dgdao.WithAutoSchema(true))
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.Mutate(context.Background(), &readOnlyFilm{Title: "Saved", Code: "A1"}))
	return dir
}

// fileStates maps each file under dir to its size, modification time and checksum.
func fileStates(t *testing.T, dir string) map[string]string {
	t.Helper()
	states := map[string]string{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer func() { _ = file.Close() }()
		hash := sha256.New()
		if _, err := io.Copy(hash, file); err != nil {
			return err
		}
		states[path] = fmt.Sprintf("%d %s %x", info.Size(), info.ModTime(), hash.Sum(nil))
		return nil
	}))
	return states
}

func TestReadOnlyProcesses(t *testing.T) {
	dir := newReadOnlyDatabase(t)
	before := fileStates(t, dir)

	readers := make([]*helper, 4)
	for i := range readers {
		readers[i] = startHelper(t, "read", dir)
	}
	for _, reader := range readers {
		reader.requireRows(t)
	}
	require.Equal(t, before, fileStates(t, dir))

	// A killed reader leaves nothing behind that affects the others.
	require.NoError(t, readers[3].cmd.Process.Kill())
	_ = readers[3].cmd.Wait()
	require.Equal(t, before, fileStates(t, dir))

	postings := fileStates(t, filepath.Join(dir, "p"))
	out, err := helperCommand("write", dir).CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(out), "Another process is using this Badger database")
	require.Equal(t, postings, fileStates(t, filepath.Join(dir, "p")))

	for _, reader := range readers[:3] {
		_, err := io.WriteString(reader.in, "\n")
		require.NoError(t, err)
		reader.requireRows(t)
		reader.stop(t)
	}
	require.Equal(t, postings, fileStates(t, filepath.Join(dir, "p")))

	writer := startHelper(t, "write", dir)
	writer.requireRows(t)
	writer.stop(t)
}

func TestReadOnlyRejectsWrites(t *testing.T) {
	dir := newReadOnlyDatabase(t)
	before := fileStates(t, dir)
	uri := "file://" + dir

	client, err := dgdao.NewClient(uri, dgdao.WithReadOnly(true))
	require.NoError(t, err)
	defer client.Close()
	second, err := dgdao.NewClient(uri, dgdao.WithReadOnly(true))
	require.NoError(t, err)
	_, err = dgdao.NewClient(uri)
	require.ErrorIs(t, err, dgdao.ErrSingletonOnly)

	ctx := context.Background()
	var saved []readOnlyFilm
	require.NoError(t, second.Query(ctx, &readOnlyFilm{}).Nodes(&saved))
	require.Len(t, saved, 1)
	uid := saved[0].UID

	raw, release, err := client.DgraphClient()
	require.NoError(t, err)
	defer release()
	for name, write := range map[string]func() error{
		"Insert": func() error { return client.Mutate(ctx, &readOnlyFilm{Title: "New"}) },
		"Update": func() error { return client.Mutate(ctx, &readOnlyFilm{UID: uid, Title: "New"}) },
		"Upsert": func() error { return client.Upsert(ctx, &readOnlyFilm{Title: "Saved"}) },
		"Delete": func() error { return client.DeleteNode(ctx, uid) },
		"GetOrInsert": func() error {
			_, err := client.GetOrInsert(ctx, &readOnlyFilm{Title: "New"})
			return err
		},
		"GetAndDelete": func() error {
			_, err := client.GetAndDelete(ctx, &readOnlyFilm{}, "Saved")
			return err
		},
		"AlterSchema":  func() error { return client.AlterSchema(ctx, "year: int .") },
		"UpdateSchema": func() error { return client.UpdateSchema(ctx, &readOnlyFilm{}) },
		"DropAll":      func() error { return client.DropAll(ctx) },
		"DropData":     func() error { return client.DropData(ctx) },
		"Duplicate": func() error {
			_, err := raw.NewTxn().Mutate(ctx, &api.Mutation{SetNquads: []byte(`<0x1> <code> "A1" .`), CommitNow: true})
			return err
		},
		"DropType": func() error {
			return raw.Alter(ctx, &api.Operation{DropOp: api.Operation_TYPE, DropValue: "readOnlyFilm"})
		},
		"Mutation": func() error { return client.Mutation(ctx).Set("title", "New").ApplyTo(uid) },
		"InTxn": func() error {
			tx := client.NewTxn(ctx)
			defer tx.Discard()
			return client.InTxn(tx).Mutate(&readOnlyFilm{UID: uid, Title: "New"})
		},
		"ConditionalUpsert": func() error {
			_, err := raw.NewTxn().Do(ctx, &api.Request{
				Query:     `{film as var(func: eq(title, "Saved"))}`,
				Mutations: []*api.Mutation{{SetNquads: []byte(`uid(film) <title> "New" .`), Cond: "@if(gt(len(film), 0))"}},
				CommitNow: true,
			})
			return err
		},
		"DropNamespace": func() error { return raw.DropNamespace(ctx, 1) },
		"AllocateUIDs": func() error {
			_, _, err := raw.AllocateUIDs(ctx, 1)
			return err
		},
		"DropAttr": func() error { return raw.Alter(ctx, &api.Operation{DropAttr: "title"}) },
		"CreateNamespace": func() error {
			_, err := raw.CreateNamespace(ctx)
			return err
		},
	} {
		require.ErrorIs(t, write(), dgdao.ErrReadOnly, name)
	}

	rows, err := client.QueryRaw(ctx, readOnlyQuery, nil)
	require.NoError(t, err)
	require.JSONEq(t, `{"films":[{"title":"Saved"}]}`, string(rows))
	client.Close()
	require.Equal(t, before, fileStates(t, dir))
}

func TestReadOnlyEngineRejectsWrites(t *testing.T) {
	dir := newReadOnlyDatabase(t)
	engine, err := dgdao.NewEngine(dgdao.NewDefaultConfig(dir).WithReadOnly(true))
	require.NoError(t, err)
	defer engine.Close()

	_, err = engine.LeaseUIDs(1)
	require.ErrorIs(t, err, dgdao.ErrReadOnly)
	_, err = engine.CreateNamespace()
	require.ErrorIs(t, err, dgdao.ErrReadOnly)
	data := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(data, "films.rdf"), []byte(`_:a <title> "New" .`), 0o600))
	require.ErrorIs(t, engine.LoadData(context.Background(), data), dgdao.ErrReadOnly)
}

// A failed load must release the engine and the database lock.
func TestReadOnlyRejectsOtherBadgerStore(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Badger does not support read-only databases on Windows")
	}
	dir := t.TempDir()
	db, err := badger.OpenManaged(badger.DefaultOptions(filepath.Join(dir, "p")).WithLogger(nil))
	require.NoError(t, err)
	require.NoError(t, db.Close())

	for range 2 {
		_, err := dgdao.NewClient("file://"+dir, dgdao.WithReadOnly(true))
		require.ErrorContains(t, err, "no dgdao database")
	}
	client, err := dgdao.NewClient("file://" + dir)
	require.NoError(t, err)
	client.Close()
}

func TestReadOnlyOpenErrors(t *testing.T) {
	dir := newReadOnlyDatabase(t)
	open := func(dir string, opts ...dgdao.ClientOpt) error {
		client, err := dgdao.NewClient("file://"+dir, opts...)
		if err != nil {
			return err
		}
		defer client.Close()
		_, err = client.QueryRaw(context.Background(), readOnlyQuery, nil)
		return err
	}
	readOnly := dgdao.WithReadOnly(true)

	_, err := dgdao.NewClient("dgraph://localhost:9080", dgdao.WithReadOnly(true))
	require.ErrorContains(t, err, "file://")

	empty := t.TempDir()
	require.Error(t, open(empty, readOnly))
	require.Empty(t, fileStates(t, empty))

	writer := startHelper(t, "write", dir)
	writer.requireRows(t)
	require.ErrorContains(t, open(dir, readOnly), "Another process is using this Badger database")
	writer.stop(t)

	lock := filepath.Join(dir, "p", "LOCK")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))
	require.ErrorIs(t, open(dir, readOnly), dgdao.ErrUncleanShutdown)
	require.NoError(t, os.Remove(lock))

	out, err := helperCommand("crash", dir).CombinedOutput()
	require.NoError(t, err, string(out))
	crashed := fileStates(t, dir)
	require.ErrorIs(t, open(dir, readOnly), dgdao.ErrUncleanShutdown)
	require.Equal(t, crashed, fileStates(t, dir))

	// Each failed open released the engine, and one writable open recovers the database.
	// Repeating both checks that a new client never reuses a closed one.
	for range 2 {
		require.NoError(t, open(dir))
		require.NoError(t, open(dir, readOnly))
	}
}
