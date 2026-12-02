package gateway

import (
	"os/exec"
	"strings"
	"testing"
)

// The layer rule: the gateway never touches Redis or MongoDB; only Logic
// (internal/store) and msg (internal/msg, internal/msgstore) do. The pattern
// covers the core and every transport under it.
func TestGatewayDoesNotImportTheStores(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "github.com/Tallinzp/goim/internal/gateway/...").CombinedOutput()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, out)
	}
	for _, dep := range strings.Fields(string(out)) {
		switch {
		case dep == "github.com/Tallinzp/goim/internal/store",
			dep == "github.com/Tallinzp/goim/internal/msgstore",
			dep == "github.com/Tallinzp/goim/internal/msg",
			strings.HasPrefix(dep, "github.com/redis/"),
			strings.HasPrefix(dep, "go.mongodb.org/"):
			t.Fatalf("internal/gateway depends on %s", dep)
		}
	}
}
