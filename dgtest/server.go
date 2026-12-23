// Package dgtest selects an isolated Dgraph instance for integration tests.
package dgtest

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/dgo/v250"
	"github.com/dgraph-io/dgo/v250/protos/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func verifiedAddress(ctx context.Context) (string, error) {
	addr := os.Getenv("DGDAO_TEST_ADDR")
	endpoint, err := netip.ParseAddrPort(addr)
	if err != nil || endpoint.Addr().String() != "127.0.0.1" || endpoint.Port() == 0 {
		return "", fmt.Errorf("invalid DGDAO_TEST_ADDR %q", addr)
	}
	project, id := os.Getenv("DGDAO_TEST_PROJECT"), os.Getenv("DGDAO_TEST_ALPHA")
	if !regexp.MustCompile("^dgdao-[0-9a-f]{32}$").MatchString(project) || !regexp.MustCompile("^[0-9a-f]{64}$").MatchString(id) {
		return "", fmt.Errorf("missing Compose project or Alpha container ID")
	}
	socket := os.Getenv("DOCKER_HOST")
	if socket == "" || os.Getenv("DOCKER_CONTEXT") != "" {
		host, err := exec.CommandContext(ctx, "docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}").Output()
		if err != nil {
			return "", fmt.Errorf("inspect Docker context: %w", err)
		}
		socket = strings.TrimSpace(string(host))
	}
	if !strings.HasPrefix(socket, "unix:///") {
		return "", fmt.Errorf("integration tests require a local Docker daemon (Unix socket)")
	}
	const format = `{{index .Config.Labels "com.docker.compose.project"}} {{index .Config.Labels "com.docker.compose.service"}} {{.State.Running}} {{range index .NetworkSettings.Ports "9080/tcp"}}{{.HostIp}}:{{.HostPort}}{{end}}`
	out, err := exec.CommandContext(ctx, "docker", "--host", socket, "container", "inspect", "--format", format, id).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("inspect Alpha: %w: %s", err, out)
	}
	if strings.TrimSpace(string(out)) != project+" alpha true "+addr {
		return "", fmt.Errorf("endpoint %s does not belong to Alpha in %s", addr, project)
	}
	return "dgraph://" + addr, nil
}

// WaitReady requires a successful query on the mapped Alpha endpoint.
func WaitReady(ctx context.Context) error {
	uri, err := verifiedAddress(ctx)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(strings.TrimPrefix(uri, "dgraph://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	db := api.NewDgraphClient(conn)
	for {
		_, err = db.Query(ctx, &api.Request{ReadOnly: true, Query: "{ q(func: uid(1)) { uid } }"})
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Dgraph readiness: %w (%v)", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}

// ServerURI returns an empty string in embedded mode. Call once per test to reset Alpha.
func ServerURI(t testing.TB) string {
	t.Helper()
	if os.Getenv("DGDAO_TEST_SERVER") != "1" {
		return ""
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	uri, err := verifiedAddress(ctx)
	if err != nil {
		t.Fatal(err)
	}
	db, err := dgo.Open(uri)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Alter(ctx, &api.Operation{DropAll: true}); err != nil {
		t.Fatalf("reset Alpha: %v", err)
	}
	return uri
}

// URI drops all data and schema in server mode. Call it once per test
// and reuse the returned URI for every client in that test.
func URI(t testing.TB) string {
	t.Helper()
	if uri := ServerURI(t); uri != "" {
		return uri
	}
	return "file://" + t.TempDir()
}
