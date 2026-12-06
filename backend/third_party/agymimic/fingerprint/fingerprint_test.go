package fingerprint

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInstallKeepsBuiltinWhenManifestHangs(t *testing.T) {
	t.Cleanup(useBuiltinIdentity)
	useBuiltinIdentity()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	prevTimeout, prevBase := startupTimeout, manifestBaseURL
	startupTimeout, manifestBaseURL = 200*time.Millisecond, srv.URL
	t.Cleanup(func() { startupTimeout, manifestBaseURL = prevTimeout, prevBase })

	start := time.Now()
	r := Install(context.Background(), Options{HTTPClient: srv.Client(), CacheDir: t.TempDir()})
	defer r.Stop()
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Install took %s, bound is %s", elapsed, startupTimeout)
	}
	if got := currentIdentity(); got != builtinIdentity() {
		t.Fatalf("identity = %+v, want the built-in one", got)
	}
}

func TestInstallKeepsBuiltinWhenManifestUnreachable(t *testing.T) {
	t.Cleanup(useBuiltinIdentity)
	useBuiltinIdentity()
	srv := httptest.NewServer(http.NotFoundHandler())
	base := srv.URL
	srv.Close() // nothing listens there now
	prevBase := manifestBaseURL
	manifestBaseURL = base
	t.Cleanup(func() { manifestBaseURL = prevBase })

	r := Install(context.Background(), Options{CacheDir: t.TempDir()})
	defer r.Stop()
	if got := currentIdentity(); got != builtinIdentity() {
		t.Fatalf("identity = %+v, want the built-in one", got)
	}
	ForceRefresh() // must not block
}

func TestInstallLoadsSavedIdentityAndRemovesLeftoverBinaries(t *testing.T) {
	t.Cleanup(useBuiltinIdentity)
	useBuiltinIdentity()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "identity.json"), `{"version":"1.5.30","buildCl":"1040000000"}`)
	writeFile(t, filepath.Join(dir, "agy-1.5.18-windows_amd64.bin"), "MZ")
	writeFile(t, filepath.Join(dir, "keep.txt"), "x")
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	prevBase := manifestBaseURL
	manifestBaseURL = srv.URL
	t.Cleanup(func() { manifestBaseURL = prevBase })

	r := Install(context.Background(), Options{HTTPClient: srv.Client(), CacheDir: dir})
	r.Stop()
	if got, want := currentIdentity(), (savedIdentity{"1.5.30", "1040000000"}); got != want {
		t.Fatalf("identity = %+v, want %+v", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "agy-1.5.18-windows_amd64.bin")); !os.IsNotExist(err) {
		t.Fatalf("leftover binary not removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); err != nil {
		t.Fatalf("unrelated file removed: %v", err)
	}
}
