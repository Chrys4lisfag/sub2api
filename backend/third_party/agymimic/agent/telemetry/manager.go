package telemetry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// Manager owns the telemetry subsystem: the kill switch, the per-account
// uploaders and their worker contexts. The relay constructs one at startup
// and calls Shutdown on stdin close (with the relay's own bounded timeout,
// independent of the already-cancelled server context).
type Manager struct {
	disabled bool
	endpoint string
	cacheDir string
	install  *Install
	ctx      context.Context
	cancel   context.CancelFunc
	logf     func(format string, a ...any)

	mu       sync.Mutex
	accounts map[string]*Uploader
	emitters map[string]*Emitter // one per conversation trajectory
}

// Off reports whether telemetry is disabled (the host's kill switch env or
// flag: every emission path no-ops when it is.
func (m *Manager) Off() bool { return m == nil || m.disabled }

// EnabledEnv is the env var the kill switch reads. The gateway installs
// ANTIGRAVITY_NATIVE_TELEMETRY; tests set it via t.Setenv.
const EnabledEnv = "ANTIGRAVITY_NATIVE_TELEMETRY"

// NewManager builds the subsystem. enabled=false (from the host flag) or
// EnabledEnv=off (from the environment) disables everything: no
// background goroutines are started and zero events are ever queued.
func NewManager(endpoint string, cacheDir string, enabled bool, logf func(string, ...any)) *Manager {
	m := &Manager{
		endpoint: endpoint,
		cacheDir: cacheDir,
		logf:     logfOrDefault(logf),
		accounts: map[string]*Uploader{},
		emitters: map[string]*Emitter{},
	}
	if !enabled || envIsOff(EnabledEnv) {
		m.disabled = true
		return m
	}
	m.install = LoadInstall(cacheDir)
	m.ctx, m.cancel = context.WithCancel(context.Background())
	return m
}

// Account returns the uploader for one account key (the relay's account
// identity), creating it on first use and starting its worker.
func (m *Manager) Account(key string) *Uploader {
	if m.Off() {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if up := m.accounts[key]; up != nil {
		return up
	}
	up := NewUploader(m.endpoint, m.logf)
	if key != "" {
		// The account's own identity: a pool sharing one logger id in its
		// window receipts would be linked exactly as if it shared one
		// installation id in its events.
		up.SetInstall(installFor(m.cacheDir, key))
	}
	up.Start(m.ctx)
	m.accounts[key] = up
	return up
}

// EmitterFor returns the Emitter for one conversation trajectory, creating it
// on first use. Emitter state (hook_seq, call index) is per trajectory, so a
// conversation's second prompt continues the sequence instead of resetting
// it — the same linkage the real CLI keeps.
func (m *Manager) EmitterFor(account, trajectory string) *Emitter {
	if m.Off() {
		return nil
	}
	m.mu.Lock()
	if e := m.emitters[trajectory]; e != nil {
		m.mu.Unlock()
		return e
	}
	m.mu.Unlock()
	// Create the uploader WITHOUT holding m.mu: Account locks it too and
	// Go mutexes are not reentrant — calling it under m.mu deadlocked the
	// first enabled EmitterFor (and with it every generation).
	up := m.Account(account)
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.emitters[trajectory]; e != nil {
		return e // lost a race: keep the first emitter
	}
	// Long-running processes would otherwise grow this map forever: idle
	// trajectories (no events for emitterIdleTTL) are evicted, newest kept.
	for k, old := range m.emitters {
		if k != trajectory && old.idleFor() > emitterIdleTTL {
			delete(m.emitters, k)
		}
	}
	e := NewEmitter(up)
	m.emitters[trajectory] = e
	return e
}

// emitterIdleTTL bounds the per-process emitter map. Emitters hold only a
// few counters and a buffer reference; 30 minutes covers any real pause
// between two turns of one conversation.
const emitterIdleTTL = 30 * time.Minute

// Shutdown stops accepting events, final-flushes every account with its own
// bounded context (window is_final=true), and waits for all workers.
// Bounded: at most timeout total, so stdin-close exits fast.
func (m *Manager) Shutdown(timeout time.Duration) {
	if m == nil || m.disabled {
		return
	}
	if m.cancel != nil {
		m.cancel()
	}
	m.mu.Lock()
	ups := make([]*Uploader, 0, len(m.accounts))
	for _, up := range m.accounts {
		ups = append(ups, up)
	}
	m.mu.Unlock()
	if len(ups) == 0 {
		return
	}
	var wg sync.WaitGroup
	// Each account's final flush gets a share of the budget.
	per := timeout / time.Duration(len(ups))
	if per < 500*time.Millisecond {
		per = 500 * time.Millisecond
	}
	for _, up := range ups {
		wg.Add(1)
		go func(up *Uploader) {
			defer wg.Done()
			up.Shutdown(per)
		}(up)
	}
	wg.Wait()
}

// BaseConfig fills the identity fields one account's Config starts from.
// The installation id and logger id are PER ACCOUNT: a pool of accounts on
// one host must not emit telemetry carrying one shared install id, which
// would link them together in Google's logs. They stay stable per account
// across restarts (persisted under the cache dir, one file per account key).
func (m *Manager) BaseConfig() Config {
	return m.baseConfigFor("")
}

// BaseConfigFor returns the identity fields for one account key. An empty
// key (unknown account, tests) keeps the process-wide install identity.
func (m *Manager) BaseConfigFor(account string) Config {
	return m.baseConfigFor(account)
}

func (m *Manager) baseConfigFor(account string) Config {
	cfg := Config{
		InstallID:  "",
		Version:    currentVersion,
		OS:         runtime.GOOS,
		Arch:       runtime.GOARCH,
		HomeDir:    homeDir(),
		Shell:      shellName(),
		StepConst:  StepConstDefault,
		UsageConst: UsageConstDefault,
	}
	if m == nil || m.install == nil {
		return cfg
	}
	if account == "" {
		cfg.InstallID = m.install.InstallationID
		return cfg
	}
	inst := installFor(m.cacheDir, account)
	cfg.InstallID = inst.InstallationID
	return cfg
}

// installFor persists one installation identity per account key, so a
// restart keeps each account's id and a pool never shares one.
func installFor(cacheDir, account string) *Install {
	return LoadInstallFor(filepath.Join(cacheDir, sanitizeAccount(account)), "telemetry-identity.json")
}

func sanitizeAccount(account string) string {
	h := sha256.Sum256([]byte(account))
	return hex.EncodeToString(h[:16])
}

// currentVersion and the platform helpers are installed by the host package
// (main) so telemetry stays free of the relay's identity plumbing; defaults
// keep the package self-contained for tests.
var (
	currentVersion = "0.0.0-test"
	homeDirFunc    = defaultHomeDir
	shellNameFunc  = defaultShell
	// platformOS/platformArch mirror the identity the relay ADVERTISES
	// (the windows_amd64 build the UA names), not the build running here;
	// telemetry contradicting the UA would be a stronger signal than absence.
	platformOS   = "windows"
	platformArch = "amd64"
)

// SetVersion installs the advertised agy version used as ide_version.
func SetVersion(v string) {
	if v != "" {
		currentVersion = v
	}
}

// SetPlatform installs the advertised os_type/arch pair (I.UAPlatform()).
func SetPlatform(osType, arch string) {
	if osType != "" {
		platformOS = osType
	}
	if arch != "" {
		platformArch = arch
	}
}

// SetHomeDir installs the user home directory the config snapshot paths use.
func SetHomeDir(dir string) {
	if dir != "" {
		homeDirFunc = func() string { return dir }
	}
}

func homeDir() string   { return homeDirFunc() }
func shellName() string { return shellNameFunc() }

func defaultHomeDir() string { return "" }
func defaultShell() string {
	if platformOS == "windows" {
		return "pwsh"
	}
	return "bash"
}

// envIsOff reports whether the kill-switch env var is set to off/0/false.
func envIsOff(name string) bool {
	switch os.Getenv(name) {
	case "off", "0", "false", "OFF":
		return true
	}
	return false
}
