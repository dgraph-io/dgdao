package dgtest

import (
	"context"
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
