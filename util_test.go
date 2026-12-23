/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package dgdao_test

import (
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	dg "github.com/dgraph-io/dgdao"
	"github.com/dgraph-io/dgdao/dgtest"
	"github.com/go-logr/stdr"
	"github.com/stretchr/testify/require"
)

// CreateTestClient creates a new dgdao client for testing purposes with a configured logger.
// It returns the client and a cleanup function that should be deferred by the caller.
func CreateTestClient(t *testing.T, uri string) (dg.Client, func()) {

	stdLogger := log.New(os.Stdout, "", log.LstdFlags)
	logger := stdr.NewWithOptions(stdLogger, stdr.Options{LogCaller: stdr.All}).WithName("dg")
	verbosity := os.Getenv("DGDAO_TEST_LOG_LEVEL")
	if verbosity == "" {
		stdr.SetVerbosity(0)
	} else {
		level, err := strconv.Atoi(verbosity)
		if err != nil {
			stdr.SetVerbosity(0)
		} else {
			stdr.SetVerbosity(level)
		}
	}

	client, err := dg.NewClient(uri, dg.WithAutoSchema(true), dg.WithLogger(logger))
	require.NoError(t, err)

	cleanup := func() {
		client.Close()

		// Properly shutdown the engine and reset the singleton state
		dg.Shutdown()
	}

	return client, cleanup
}

// GetTempDir returns a temporary directory for testing purposes.
// It creates a unique directory for each test and registers a cleanup function to remove it.
// On Windows, it uses the standard temp directory and creates a unique directory for each test.
// On other platforms, it uses the standard toolchain TempDir function.
func GetTempDir(t *testing.T) string {
	if runtime.GOOS == "windows" {
		baseDir := os.TempDir()
		testName := t.Name()
		testName = strings.ReplaceAll(testName, "/", "_")
		testName = strings.ReplaceAll(testName, "\\", "_")
		testName = strings.ReplaceAll(testName, ":", "_")

		tempDir := filepath.Join(baseDir, "dgdao_test_"+testName)

		err := os.MkdirAll(tempDir, 0755)
		if err != nil {
			t.Logf("Failed to create temp directory %s: %v, falling back to standard temp dir", tempDir, err)
			return os.TempDir()
		}

		t.Cleanup(func() {
			runtime.GC()
			time.Sleep(200 * time.Millisecond)

			if err := os.RemoveAll(tempDir); err != nil {
				t.Logf("Warning: failed to remove temp directory %s: %v", tempDir, err)
			}
		})

		return tempDir
	}
	return t.TempDir()
}

// testURICases selects the configured backend for the client test matrix.
func testURICases(t *testing.T) []struct{ name, uri string } {
	if uri := dgtest.ServerURI(t); uri != "" {
		return []struct{ name, uri string }{{"DgraphURI", uri}}
	}
	return []struct{ name, uri string }{{"FileURI", "file://" + GetTempDir(t)}}
}
