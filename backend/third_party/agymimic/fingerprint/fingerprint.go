// Package fingerprint keeps the agy identity agymimic advertises (version and
// build changelist in the User-Agent, always windows/amd64) on the current
// agy release. A newer release is advertised only once its changelist has
// been read from the release's windows_amd64 artifact with bounded HTTP Range
// requests; the last verified pair is kept in CacheDir/identity.json.
package fingerprint

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"time"

	I "github.com/koval/agymimic/internal"
)

// Options configures Install.
type Options struct {
	// HTTPClient performs manifest and range requests. Default: a fresh
	// http.Client; every request is bounded by its own context timeout.
	HTTPClient *http.Client
	// CacheDir holds identity.json. Empty persists nothing.
	CacheDir string
	// Logger receives progress lines. Default: discard.
	Logger func(format string, args ...any)
}

// Refresher is the running identity updater returned by Install.
type Refresher struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Unexported knobs, replaced by tests.
var (
	startupTimeout  = 30 * time.Second
	manifestBaseURL = I.UpdaterManifestBaseURL
)

// Install loads the saved identity, waits up to 30 s for the start-up release
// check, then keeps checking every 3 h and on ForceRefresh until ctx ends or
// Stop is called. Whatever the check's outcome, the advertised identity is a
// (version, changelist) pair from one real release: the built-in one, the
// saved one, or a newly verified one.
func Install(ctx context.Context, opts Options) *Refresher {
	logf := opts.Logger
	if logf == nil {
		logf = func(string, ...any) {}
	}
	httpc := opts.HTTPClient
	if httpc == nil {
		httpc = &http.Client{}
	}
	path := ""
	if opts.CacheDir != "" {
		if err := os.MkdirAll(opts.CacheDir, 0o700); err != nil {
			logf("fingerprint: cache dir %s unusable, not persisting the identity: %v", opts.CacheDir, err)
		} else {
			removeLeftoverBinaries(opts.CacheDir, logf)
			path = filepath.Join(opts.CacheDir, "identity.json")
			loadIdentity(path)
		}
	}

	u := newIdentityUpdater(path, httpc, func(f string, a ...any) { logf("fingerprint: "+f, a...) })
	u.base = manifestBaseURL
	I.SetForceRefreshFingerprint(func() {
		logf("fingerprint: version rejected upstream (advertising %s), requesting a release check", I.LatestAntigravityVersion())
		u.versionRejected()
	})

	runCtx, cancel := context.WithCancel(ctx)
	r := &Refresher{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		u.run(runCtx)
	}()

	timer := time.NewTimer(startupTimeout)
	defer timer.Stop()
	select {
	case <-u.firstDone:
		logf("fingerprint: startup identity version=%s cl=%s", I.LatestAntigravityVersion(), I.LatestBuildCL())
	case <-timer.C:
		logf("fingerprint: startup check still running after %s, advertising version=%s cl=%s", startupTimeout, I.LatestAntigravityVersion(), I.LatestBuildCL())
	case <-ctx.Done():
	}
	return r
}

// Stop ends the background updater and waits for it to exit.
func (r *Refresher) Stop() {
	if r == nil {
		return
	}
	I.SetForceRefreshFingerprint(nil)
	r.cancel()
	<-r.done
}

// ForceRefresh asks the installed updater for an immediate release check,
// at most once per 5 minutes. It never blocks and is a no-op before Install.
// The gateway calls it when upstream answers "no longer supported".
func ForceRefresh() {
	I.ForceRefreshFingerprint()
}

// AdvertisedVersion is the agy version currently advertised in the
// User-Agent; AdvertisedPlatform the os_type/arch pair it names. Exposed so
// sibling packages (the Clearcut telemetry) can echo the same identity.
func AdvertisedVersion() string { return I.LatestAntigravityVersion() }

// AdvertisedPlatform returns the advertised os_type / arch pair.
func AdvertisedPlatform() (osType, arch string) { return I.UAPlatform() }

// removeLeftoverBinaries deletes agy-*.bin downloads (~280 MB each) left in
// dir by the full-binary fingerprinter this package replaced.
func removeLeftoverBinaries(dir string, logf func(string, ...any)) {
	matches, _ := filepath.Glob(filepath.Join(dir, "agy-*.bin"))
	for _, m := range matches {
		if err := os.Remove(m); err != nil {
			logf("fingerprint: removing leftover %s: %v", m, err)
		}
	}
}
