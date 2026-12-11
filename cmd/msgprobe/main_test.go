package main

import (
	"bytes"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Tallinzp/goim/internal/auth"
	"github.com/Tallinzp/goim/internal/wire"
)

// runCaptured runs run with args and returns its exit code and stderr.
func runCaptured(t *testing.T, args ...string) (int, string) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	saved := os.Stderr
	os.Stderr = f
	code := run(args, &bytes.Buffer{})
	os.Stderr = saved
	b, _ := os.ReadFile(f.Name())
	return code, string(b)
}

// writeEnv writes a valid stack.env for one gateway gw-0 and returns its path.
func writeEnv(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	k, _ := auth.GenerateKey("k1")
	doc, _ := auth.MarshalPrivateJWK(k)
	noise, _ := wire.GenerateKey()
	os.WriteFile(filepath.Join(dir, "jwt.jwk"), doc, 0o600)
	env := "GATEWAY_ADDRS=127.0.0.1:1\nGATEWAY_IDS=gw-0\nNOISE_KEY_ID=1\nNOISE_PUBLIC=" +
		base64.StdEncoding.EncodeToString(noise.Public) + "\nJWT_KEY=" + filepath.Join(dir, "jwt.jwk") + "\n"
	os.WriteFile(filepath.Join(dir, "stack.env"), []byte(env), 0o644)
	return filepath.Join(dir, "stack.env")
}

func TestRunRejectsBadArguments(t *testing.T) {
	if code, stderr := runCaptured(t); code != 2 || !strings.Contains(stderr, "-env") {
		t.Errorf("no arguments: exit %d, stderr %q; want 2 naming -env", code, stderr)
	}
	if code, _ := runCaptured(t, "-env", "/no/such/file"); code != 2 {
		t.Errorf("a missing env file: exit %d, want 2", code)
	}
	if code, stderr := runCaptured(t, "-env", writeEnv(t), "-timeout", "0s"); code != 2 {
		t.Errorf("-timeout 0s: exit %d (stderr %q), want 2", code, stderr)
	}
}

// The small message must come inline only in a fresh conversation: in an
// old one (a reused -uid-prefix) the new device holds nothing, so its first
// notify starts a pull (the SDK gap rule).
func TestInlineRequiredOnlyForAFreshConversation(t *testing.T) {
	for _, c := range []struct {
		first  int64
		byPull bool
		want   bool
	}{{1, false, true}, {1, true, false}, {3, false, true}, {3, true, true}} {
		if got := inlineOK(c.first, c.byPull); got != c.want {
			t.Errorf("inlineOK(%d, %v) = %v, want %v", c.first, c.byPull, got, c.want)
		}
	}
}
