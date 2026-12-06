// Twin: omp-agy-direct relay/internal/version.go; keep the two in step.

package internal

import (
	"sync"
)

var (
	versionMu     sync.RWMutex
	cachedVersion = DefaultAntigravityVersion
	cachedBuildCL = DefaultBuildCL
	cachedUAOS    = "windows"
	cachedUAArch  = "amd64"
)

// LatestBuildCL returns the google3 changelist real agy advertises in its
// User-Agent ("cl=<n>") for the currently advertised version.
func LatestBuildCL() string {
	versionMu.RLock()
	defer versionMu.RUnlock()
	return cachedBuildCL
}

// UAPlatform returns the os_type / arch pair advertised in the User-Agent:
// windows/amd64, the platform whose binary the advertised identity is read from.
func UAPlatform() (osType, arch string) {
	versionMu.RLock()
	defer versionMu.RUnlock()
	return cachedUAOS, cachedUAArch
}

// SetLiveIdentity atomically publishes the advertised version together with
// the build changelist read from that same release. Empty arguments leave the
// corresponding field unchanged.
func SetLiveIdentity(version, buildCL string) {
	versionMu.Lock()
	defer versionMu.Unlock()
	if version != "" {
		cachedVersion = version
	}
	if buildCL != "" {
		cachedBuildCL = buildCL
	}
}

// LatestAntigravityVersion returns the version string to advertise.
func LatestAntigravityVersion() string {
	versionMu.RLock()
	defer versionMu.RUnlock()
	return cachedVersion
}

// Force-refresh hook: the gateway calls ForceRefreshFingerprint when upstream
// rejects the advertised version ("no longer supported"). fingerprint.Install
// registers the identity updater's rate-limited, non-blocking re-check here.
var (
	forceRefreshMu sync.RWMutex
	forceRefreshFn func()
)

// SetForceRefreshFingerprint registers the force-refresh callback; nil clears
// it. fn must not block.
func SetForceRefreshFingerprint(fn func()) {
	forceRefreshMu.Lock()
	forceRefreshFn = fn
	forceRefreshMu.Unlock()
}

// ForceRefreshFingerprint asks the registered updater for an immediate
// release check. No-op when none is installed.
func ForceRefreshFingerprint() {
	forceRefreshMu.RLock()
	fn := forceRefreshFn
	forceRefreshMu.RUnlock()
	if fn != nil {
		fn()
	}
}
