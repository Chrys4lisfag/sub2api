package service

import (
	"os"
	"testing"

	"github.com/koval/agymimic/agent/telemetry"
)

// TestMain defaults the Clearcut telemetry kill switch OFF for the whole
// package. Without this, every native test that serves a generation would
// build the production telemetry manager and POST real batches to
// play.googleapis.com with fake tokens - actual network calls to Google
// from the unit-test binary, plus async uploader workers polluting later
// tests. The telemetry tests opt back in via nativeTelemetryTestEnv (which
// clears the env and builds an explicit enabled manager pointed at a local
// capture server); an explicit env value from the caller is left alone.
func TestMain(m *testing.M) {
	if os.Getenv(telemetry.EnabledEnv) == "" {
		_ = os.Setenv(telemetry.EnabledEnv, "off")
	}
	os.Exit(m.Run())
}
