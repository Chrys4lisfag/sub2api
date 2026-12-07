package telemetry

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Install holds the per-install identifiers the CLI persists and replays on
// every run: an installation UUID (the hub store's installation_id) and a
// random int64 logger id for the 2992 window records. They live in the relay
// cache dir so successive runs report the same identity, as a real install
// does. All values are generated; nothing is copied from a capture.
type Install struct {
	InstallationID string
	LoggerID       uint64
}

type installFile struct {
	InstallationID string `json:"installation_id"`
	LoggerID       int64  `json:"logger_id"`
}

var (
	installMu sync.Mutex
	install   *Install
)

// LoadInstall returns the persisted install identity, creating it on first
// use. An empty dir leaves everything generated per process (still a stable,
// plausible identity for one run).
// LoadInstallFor loads (creating on first use) the installation identity
// for one account key: identity is per account, never shared across a pool.
func LoadInstallFor(dir, file string) *Install {
	installMu.Lock()
	defer installMu.Unlock()
	perAccountMu.Lock()
	defer perAccountMu.Unlock()
	if inst := perAccount[dir]; inst != nil {
		return inst
	}
	path := ""
	if dir != "" {
		path = filepath.Join(dir, file)
		if raw, err := os.ReadFile(path); err == nil {
			var f installFile
			if parseInstall(raw, &f) {
				inst := &Install{InstallationID: f.InstallationID, LoggerID: uint64(f.LoggerID)}
				perAccount[dir] = inst
				return inst
			}
		}
	}
	id, _ := randomUUID()
	var b [8]byte
	_, _ = rand.Read(b[:])
	inst := &Install{InstallationID: id, LoggerID: binary.LittleEndian.Uint64(b[:]) | 1}
	raw, _ := json.Marshal(installFile{InstallationID: inst.InstallationID, LoggerID: int64(inst.LoggerID)})
	if dir != "" {
		_ = os.MkdirAll(dir, 0o700)
		_ = os.WriteFile(filepath.Join(dir, file), raw, 0o600)
	}
	perAccount[dir] = inst
	return inst
}

var (
	perAccountMu sync.Mutex
	perAccount   = map[string]*Install{}
)

func LoadInstall(dir string) *Install {
	installMu.Lock()
	defer installMu.Unlock()
	if install != nil {
		return install
	}
	path := ""
	if dir != "" {
		path = filepath.Join(dir, "telemetry-identity.json")
		if raw, err := os.ReadFile(path); err == nil {
			var f installFile
			if parseInstall(raw, &f) {
				install = &Install{InstallationID: f.InstallationID, LoggerID: uint64(f.LoggerID)}
				return install
			}
		}
	}
	id, _ := randomUUID()
	var b [8]byte
	_, _ = rand.Read(b[:])
	inst := &Install{InstallationID: id, LoggerID: binary.LittleEndian.Uint64(b[:]) | 1}
	if path != "" {
		if raw, err := json.Marshal(installFile{InstallationID: inst.InstallationID, LoggerID: int64(inst.LoggerID)}); err == nil {
			_ = os.WriteFile(path, raw, 0o600)
		}
	}
	install = inst
	return inst
}

func parseInstall(raw []byte, f *installFile) bool {
	if json.Unmarshal(raw, f) != nil {
		return false
	}
	if !isUUID(f.InstallationID) || f.LoggerID == 0 {
		return false
	}
	return true
}

func isUUID(s string) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return false
	}
	for i, c := range s {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if !strings.ContainsRune("0123456789abcdefABCDEF-", c) {
			return false
		}
	}
	return true
}

func randomUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	const hex = "0123456789abcdef"
	out := make([]byte, 36)
	pos := 0
	for i, v := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[pos] = '-'
			pos++
		}
		out[pos] = hex[v>>4]
		out[pos+1] = hex[v&0xf]
		pos += 2
	}
	return string(out), nil
}
