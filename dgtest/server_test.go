package dgtest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestRejectUnownedServer(t *testing.T) {
	t.Setenv("DGDAO_TEST_PROJECT", "")
	for _, addr := range []string{"", "localhost:9080", "127.0.0.1:9080", "example.com:9080", "127.0.0.1:0"} {
		t.Setenv("DGDAO_TEST_ADDR", addr)
		if _, err := verifiedAddress(context.Background()); err == nil {
			t.Fatalf("accepted unowned endpoint %q", addr)
		}
	}
}

func TestRejectRemoteDocker(t *testing.T) {
	dir := t.TempDir()
	const docker = `#!/bin/sh
if [ "$1" = context ]; then
    echo ssh://remote
    exit 0
fi
touch "$MARKER"
echo "$DGDAO_TEST_PROJECT alpha true $DGDAO_TEST_ADDR"
`
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(docker), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("DOCKER_CONTEXT", "")
	t.Setenv("MARKER", filepath.Join(dir, "called"))
	t.Setenv("DGDAO_TEST_PROJECT", "dgdao-"+strings.Repeat("a", 32))
	t.Setenv("DGDAO_TEST_ALPHA", strings.Repeat("b", 64))
	t.Setenv("DGDAO_TEST_ADDR", "127.0.0.1:9080")
	for _, host := range []string{"tcp://remote:2375", ""} {
		t.Setenv("DOCKER_HOST", host)
		if _, err := verifiedAddress(t.Context()); err == nil {
			t.Fatal("accepted remote Docker endpoint")
		}
		if err := exec.CommandContext(t.Context(), "bash", "run.sh").Run(); err == nil {
			t.Fatal("accepted remote Compose project")
		}
		if _, err := os.Stat(os.Getenv("MARKER")); !os.IsNotExist(err) {
			t.Fatal("used remote Docker daemon")
		}
	}
}
