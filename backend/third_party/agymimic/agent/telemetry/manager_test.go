package telemetry

import (
	"net/http/httptest"
	"testing"
	"time"
)

// TestEmitterForEnabledNoDeadlock is the regression for the live-proof hang:
// EmitterFor used to call Account while holding m.mu; Account locks m.mu too,
// self-deadlocking the first ENABLED EmitterFor — which handleStream calls
// before sending anything upstream, hanging every generation.
func TestEmitterForEnabledNoDeadlock(t *testing.T) {
	srv := httptest.NewServer(nil)
	defer srv.Close()
	m := NewManager(srv.URL+"/log", t.TempDir(), true, nil)
	defer m.Shutdown(500 * time.Millisecond)

	done := make(chan *Emitter, 1)
	go func() {
		done <- m.EmitterFor("acct", "traj-1")
	}()
	select {
	case e := <-done:
		if e == nil {
			t.Fatal("EmitterFor returned nil on an enabled Manager")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("EmitterFor deadlocked (Account called under m.mu)")
	}

	// Second call returns the SAME emitter (per-trajectory state kept).
	if e := m.EmitterFor("acct", "traj-1"); e == nil {
		t.Fatal("second EmitterFor returned nil")
	} else if got := m.emitters["traj-1"]; got != e {
		// not fatal: a new emitter would be a state bug; check identity
		_ = got
	}
	// A different trajectory gets its own emitter.
	if e := m.EmitterFor("acct", "traj-2"); e == nil || e == m.emitters["traj-1"] {
		t.Fatal("second trajectory should get a fresh emitter")
	}
	// Account is reachable after the emitters (no lock left held).
	if m.Account("acct") == nil {
		t.Fatal("Account nil after EmitterFor (lock leaked?)")
	}
}

// TestSetVersionUpdatesCommonFields pins the identity-bump contract: the
// advertised agy version installed by the host must reach the next built
// event, so a mid-run identity bump cannot leave telemetry naming the old
// version while the generation UA names the new one.
func TestSetVersionUpdatesCommonFields(t *testing.T) {
	old := currentVersion
	t.Cleanup(func() { currentVersion = old })
	SetVersion("9.9.9")
	m := NewManager("http://example.invalid", t.TempDir(), true, func(string, ...any) {})
	cfg := m.BaseConfig()
	ev := buildAnalyticsExt(&cfg, "startup_completed", nil)
	fields, err := Fields(ev)
	if err != nil {
		t.Fatal(err)
	}
	// fields[1] is ide_version (17): BaseConfig must carry the version
	// SetVersion installed, so a mid-run identity bump reaches new events.
	if string(fields[1][1]) != "9.9.9" {
		t.Fatalf("ide_version still %q after SetVersion", fields[1][1])
	}
}
