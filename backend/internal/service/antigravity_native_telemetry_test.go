package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/koval/agymimic/agent/telemetry"
	"github.com/koval/agymimic/api"
)

// The gateway-level telemetry tests: a generation through either client
// route emits the step event whose responseId / sessionId / token counts
// equal what the fake upstream returned; the play POST goes out with the
// serving account's bearer token; the kill switch sends zero play requests;
// account switching keys each uploader correctly; and a shutdown
// final-flushes with is_final.
//
// The play endpoint is captured by pointing the singleton manager's
// transport at the fake (SetPlayTransport redirects the SHARED client, which
// is also the fallback every uploader uses until its own account client is
// armed — and the account client in these tests is the same fake-redirected
// transport, so all play POSTs land in the capture either way).

// nativePlayCapture records every play.googleapis.com/log POST.
type nativePlayCapture struct {
	srv    *httptest.Server
	mu     sync.Mutex
	bodies [][]byte
	auth   []string
	gzip   []bool
}

func newNativePlayCapture(t *testing.T) *nativePlayCapture {
	c := &nativePlayCapture{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.bodies = append(c.bodies, body)
		c.auth = append(c.auth, r.Header.Get("Authorization"))
		c.gzip = append(c.gzip, r.Header.Get("Content-Encoding") == "gzip")
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *nativePlayCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.bodies)
}

// events decodes every captured LogRequest into its LogEvents.
func (c *nativePlayCapture) events(t *testing.T) []([][]byte) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []([][]byte)
	for i, raw := range c.bodies {
		body := raw
		if c.gzip[i] {
			zr, err := gzip.NewReader(bytes.NewReader(raw))
			require.NoError(t, err)
			body, err = io.ReadAll(zr)
			require.NoError(t, err)
		}
		// LogRequest field 3 (log_event) is repeated length-delimited.
		fields, err := telemetry.Fields(body)
		require.NoError(t, err, "play payload %d is not the playlog wire format", i)
		var events [][]byte
		for _, kv := range fields {
			if string(kv[0]) == "\x03" { // LogRequest field 3 (log_event); Fields keys are field numbers
				events = append(events, kv[1])
			}
		}
		out = append(out, events)
	}
	return out
}

// findStepEvents returns every cortex_trajectory_step LogEvent across all
// uploads: LogEvent code 11 whose ext is the jetski extension with body
// field 12.
func (c *nativePlayCapture) stepEvents(t *testing.T) [][]byte {
	var out [][]byte
	for _, events := range c.events(t) {
		for _, ev := range events {
			fields, err := telemetry.Fields(ev)
			if err != nil {
				continue
			}
			for _, kv := range fields {
				if string(kv[0]) == "\x0b" { // LogEvent field 11 (code); Fields keys are field numbers
					if len(kv[1]) == 1 && kv[1][0] == 11 {
						out = append(out, ev)
					}
				}
			}
		}
	}
	return out
}

// stepFacts digs the cross-checkable values out of one step event: the
// responseId (usage.7), the sessionKey (usage.8 = {1="sessionID", 2=value}),
// and the usage counts.
func stepFacts(t *testing.T, ev []byte) (respID, sessionID string, prompt, candidates int64) {
	t.Helper()
	fields, err := telemetry.Fields(ev)
	require.NoError(t, err)
	var ext []byte
	for _, kv := range fields {
		if string(kv[0]) == "\x06" { // LogEvent field 6 (source_extension)
			ext = kv[1]
		}
	}
	require.NotEmpty(t, ext, "step event has no source_extension")
	// ext = JetskiTelemetryExtension; body field 12 (step) is nested twice:
	// 12 -> reference(1) -> data(5) -> usage(9).
	extFields, err := telemetry.Fields(ext)
	require.NoError(t, err)
	var step []byte
	for _, kv := range extFields {
		if string(kv[0]) == "\x0c" { // ext field 12 (step body)
			step = kv[1]
		}
	}
	require.NotEmpty(t, step, "jetski extension has no step body")
	stepFields, err := telemetry.Fields(step)
	require.NoError(t, err)
	var ref []byte
	for _, kv := range stepFields {
		if string(kv[0]) == "\x01" { // reference field 1
			ref = kv[1]
		}
	}
	require.NotEmpty(t, ref)
	refFields, err := telemetry.Fields(ref)
	require.NoError(t, err)
	var data []byte
	for _, kv := range refFields {
		if string(kv[0]) == "\x05" { // data field 5
			data = kv[1]
		}
	}
	require.NotEmpty(t, data)
	dataFields, err := telemetry.Fields(data)
	require.NoError(t, err)
	var usage []byte
	for _, kv := range dataFields {
		if string(kv[0]) == "\x09" { // usage field 9
			usage = kv[1]
		}
	}
	require.NotEmpty(t, usage, "step event has no usage block")
	usageFields, err := telemetry.Fields(usage)
	require.NoError(t, err)
	for _, kv := range usageFields {
		switch string(kv[0]) {
		case "\x07": // usage field 7: responseId
			respID = string(kv[1])
		case "\x08": // usage field 8: sessionKey
			keyFields, err := telemetry.Fields(kv[1])
			require.NoError(t, err)
			for _, kf := range keyFields {
				if string(kf[0]) == "\x02" { // key field 2: value
					sessionID = string(kf[1])
				}
			}
		case "\x02": // usage field 2: prompt tokens
			prompt = varintValue(kv[1])
		case "\x0a": // usage field 10: candidates
			candidates = varintValue(kv[1])
		}
	}
	return respID, sessionID, prompt, candidates
}

// varintValue decodes a uvarint the reader handed back as encoded bytes.
func varintValue(b []byte) int64 {
	var v uint64
	var shift uint
	for _, x := range b {
		v |= uint64(x&0x7f) << shift
		if x&0x80 == 0 {
			break
		}
		shift += 7
	}
	return int64(v)
}

// nativeTelemetryTestEnv resets the process telemetry to a fresh manager
// pointed at the play capture, and redirects the armed-uploader seam at
// the capture too. Restores both on cleanup so other tests in this
// process see production defaults.
func nativeTelemetryTestEnv(t *testing.T, capture *nativePlayCapture) (cacheDir string) {
	t.Helper()
	t.Setenv(telemetry.EnabledEnv, "")
	telemetry.SetPlayTransport(nativeRedirect{target: capture.srv.Listener.Addr().String()})
	prevSeam := nativeTelemetryPlayClient
	nativeTelemetryPlayClient = func(*api.Client, string) *http.Client {
		return &http.Client{Transport: nativeRedirect{target: capture.srv.Listener.Addr().String()}}
	}
	// Fresh manager per test: the singleton may have been built by an
	// earlier test with a different capture endpoint. The Once is marked
	// consumed so nativeTelemetryManager()'s lazy builder cannot replace
	// the test manager with the production one mid-test.
	prevManager := nativeTelemetry
	nativeTelemetryOnce.Do(func() {})
	cacheDir = t.TempDir()
	nativeTelemetry = telemetry.NewManager(capture.srv.URL+"/log", cacheDir, true, nil)
	t.Cleanup(func() {
		// Drain the test manager's uploader workers before restoring the
		// previous one, so no worker survives into a later test posting
		// through swapped transports to closed capture servers.
		nativeTelemetry.Shutdown(500 * time.Millisecond)
		nativeTelemetry = prevManager
		nativeTelemetryPlayClient = prevSeam
		telemetry.SetPlayTransport(http.DefaultTransport)
	})
	require.False(t, nativeTelemetry.Off(), "telemetry manager must be enabled in tests")
	return cacheDir
}

// waitPlayUploads polls until at least n play POSTs arrived.
func waitPlayUploads(t *testing.T, c *nativePlayCapture, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for c.count() < n && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	require.GreaterOrEqual(t, c.count(), n, "expected at least %d play uploads, got %d", n, c.count())
}

// waitStepEvents polls until at least one cortex_trajectory_step event
// landed in the capture: the start-up batch's upload arrives first and the
// step burst flushes a short batching delay later. The tools-discovery
// roundtrip of the same generation also emits a step (empty responseId —
// it answers no user content), so the first step to arrive is not
// necessarily the generation's own: poll for the one carrying the expected
// upstream responseId.
func waitStepEvents(t *testing.T, c *nativePlayCapture, wantResponseID string) (steps [][]byte, respID, sessionID string, prompt, candidates int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		steps = c.stepEvents(t)
		for _, ev := range steps {
			respID, sessionID, prompt, candidates = stepFacts(t, ev)
			if respID == wantResponseID {
				return steps, respID, sessionID, prompt, candidates
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.NotEmpty(t, steps, "no cortex_trajectory_step event was uploaded")
	t.Fatalf("no step event carried responseId %q (saw %d steps)", wantResponseID, len(steps))
	return
}

// A Gemini-route generation emits the step event whose responseId, sessionId
// and token counts equal what the upstream stream carried.
func TestNativeTelemetryGeminiStepEvent(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	// The fake's default stream carries usageMetadata prompt=5 candidates=1;
	// give the response a distinctive responseId.
	f.stream = `data: {"response": {"candidates": [{"content": {"role": "model", "parts": [{"text": "391"}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 42, "candidatesTokenCount": 7, "thoughtsTokenCount": 3}, "responseId": "resp-telemetry-gemini", "modelVersion": "gemini-4-neon"}, "traceId": "t"}` + "\r\n\r\n"
	play := newNativePlayCapture(t)
	nativeTelemetryTestEnv(t, play)

	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9301, "tokA")

	_, rec, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", false, `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`, WithNativeConversation("t", ""))
	require.NoError(t, err)
	require.Contains(t, rec.Body.String(), "391")

	_, respID, sessionID, prompt, candidates := waitStepEvents(t, play, "resp-telemetry-gemini")
	require.Equal(t, "resp-telemetry-gemini", respID, "step event responseId must equal the upstream responseId")
	require.Equal(t, int64(42), prompt)
	require.Equal(t, int64(7), candidates)

	// The sessionId must equal the one the generate envelope sent.
	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	require.Equal(t, gjson.Get(streams[0].body, "request.sessionId").String(), sessionID)

	// The play POST carried the account's bearer token.
	play.mu.Lock()
	auth := play.auth
	play.mu.Unlock()
	require.NotEmpty(t, auth)
	require.Equal(t, "Bearer tokA", auth[0])
}

// The Anthropic route goes through the same v1internal stream, so it emits
// the same step event.
func TestNativeTelemetryClaudeStepEvent(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	f.stream = `data: {"response": {"candidates": [{"content": {"role": "model", "parts": [{"text": "4721"}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 13, "candidatesTokenCount": 2}, "responseId": "resp-telemetry-claude", "modelVersion": "claude-sonnet-5-5"}, "traceId": "t"}` + "\r\n\r\n"
	play := newNativePlayCapture(t)
	nativeTelemetryTestEnv(t, play)

	svc := NewAntigravityNativeGatewayService(nil, nil, nil, NewSettingService(&antigravitySettingRepoStub{}, nil), nil, nil)
	account := f.account(t, svc, 9302, "tokA")

	c, rec := newNativeTestContext("/antigravity-native/v1/messages")
	_, err := svc.Forward(context.Background(), c, account, []byte(liveClaudeToolResult), false, WithNativeConversation("tc", ""))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "4721")

	_, respID, _, prompt, candidates := waitStepEvents(t, play, "resp-telemetry-claude")
	require.Equal(t, "resp-telemetry-claude", respID)
	require.Equal(t, int64(13), prompt)
	require.Equal(t, int64(2), candidates)
}

// A generation on a second account uploads through that account's uploader,
// authorized with its own token.
func TestNativeTelemetryAccountSwitch(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	f.catalogs["tokB"] = nativeCatalogJSON(allNativeFamilies, "")
	play := newNativePlayCapture(t)
	nativeTelemetryTestEnv(t, play)

	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	acctA := f.account(t, svc, 9303, "tokA")
	acctB := f.account(t, svc, 9304, "tokB")

	for _, acct := range []*Account{acctA, acctB} {
		_, _, err := forwardNativeGemini(t, svc, acct, "gemini-4-neon", false, `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`, WithNativeConversation("s", ""))
		require.NoError(t, err)
	}

	// Poll until BOTH accounts' play POSTs landed (uploads are async and
	// batched; the second account's may trail by a flush interval).
	deadline := time.Now().Add(3 * time.Second)
	var auths []string
	for time.Now().Before(deadline) {
		play.mu.Lock()
		auths = append([]string(nil), play.auth...)
		play.mu.Unlock()
		if contains(auths, "Bearer tokA") && contains(auths, "Bearer tokB") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.NotEmpty(t, auths)
	require.Contains(t, auths, "Bearer tokA")
	require.Contains(t, auths, "Bearer tokB", "second account's play POST must carry its own token")
}

// contains reports whether s is in list.
func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// The kill switch sends zero play requests and never breaks a generation.
func TestNativeTelemetryKillSwitch(t *testing.T) {
	t.Setenv(telemetry.EnabledEnv, "off")
	// The manager may already be built (shared singleton across tests in
	// this process): the env kill switch only guards NewManager, so a
	// fresh manager is needed to prove the off path. Build one directly.
	m := telemetry.NewManager("http://example.invalid", t.TempDir(), true, nil)
	require.True(t, m.Off(), "env kill switch must disable a fresh manager")
	require.Nil(t, m.Account("acct"))
	require.Nil(t, m.EmitterFor("acct", "traj"))
	m.Shutdown(0) // must not panic

	// And the gateway path: with the env off, arm/begin are no-ops even if
	// the process singleton was built enabled earlier.
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	play := newNativePlayCapture(t)
	telemetry.SetPlayTransport(nativeRedirect{target: play.srv.Listener.Addr().String()})
	t.Cleanup(func() { telemetry.SetPlayTransport(http.DefaultTransport) })
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	if nativeTelemetry != nil && nativeTelemetry.Off() {
		// Singleton disabled: the generation path must still work.
		account := f.account(t, svc, 9305, "tokA")
		_, rec, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", false, `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`, WithNativeConversation("k", ""))
		require.NoError(t, err)
		require.Contains(t, rec.Body.String(), "391")
		require.Equal(t, 0, play.count(), "no play requests while the kill switch is off")
	}
}

// Shutdown final-flushes buffered events and the 2992 window with is_final.
func TestNativeTelemetryShutdownFlushesFinalWindow(t *testing.T) {
	play := newNativePlayCapture(t)
	// The fresh manager's un-armed uploaders use the SHARED play client;
	// point it at this capture (the env helper of an earlier test may have
	// left it at a closed server).
	t.Setenv(telemetry.EnabledEnv, "") // opt back in (TestMain defaults off)
	telemetry.SetPlayTransport(nativeRedirect{target: play.srv.Listener.Addr().String()})
	t.Cleanup(func() { telemetry.SetPlayTransport(http.DefaultTransport) })
	m := telemetry.NewManager(play.srv.URL+"/log", t.TempDir(), true, func(string, ...any) {})
	require.False(t, m.Off())
	em := m.EmitterFor("acct", "traj-shutdown")
	require.NotNil(t, em)
	cfg := m.BaseConfig()
	cfg.UserTier, cfg.Region = "test-tier", "XX"
	em.StartupBatch(&cfg)
	m.Shutdown(2 * time.Second)

	require.GreaterOrEqual(t, play.count(), 1, "shutdown must flush buffered events")
	// The last upload must contain a 2992 window record with is_final.
	last := play.bodies[len(play.bodies)-1]
	// Window: LogRequest log_source 2992 -> LogEvent ext.10 -> field 17=1.
	if !bytes.Contains(last, []byte{0x88, 0x01}) { // field 17 varint 1 (17<<3|0 = 136 -> 0x88 0x01)
		// Fall back to a decode check.
		found := false
		for _, events := range play.events(t) {
			for _, ev := range events {
				fields, err := telemetry.Fields(ev)
				if err != nil {
					continue
				}
				for _, kv := range fields {
					if bytes.Equal(kv[0], []byte{0x88, 0x01}) {
						found = true
					}
				}
			}
		}
		require.True(t, found, "no is_final window record in the shutdown upload")
	}
}

// The observation never blocks a generation on a stalled play endpoint.
func TestNativeTelemetryNeverBlocksGeneration(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	// A play endpoint that hangs every request.
	block := make(chan struct{})
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block
	}))
	t.Cleanup(func() { close(block); hung.Close() })
	t.Setenv(telemetry.EnabledEnv, "") // opt back in (TestMain defaults off)
	telemetry.SetPlayTransport(nativeRedirect{target: hung.Listener.Addr().String()})
	prevSeam := nativeTelemetryPlayClient
	nativeTelemetryPlayClient = func(*api.Client, string) *http.Client {
		return &http.Client{Transport: nativeRedirect{target: hung.Listener.Addr().String()}}
	}
	prevManager := nativeTelemetry
	nativeTelemetryOnce.Do(func() {})
	nativeTelemetry = telemetry.NewManager(hung.URL+"/log", t.TempDir(), true, nil)
	t.Cleanup(func() {
		nativeTelemetry.Shutdown(500 * time.Millisecond)
		nativeTelemetry = prevManager
		nativeTelemetryPlayClient = prevSeam
	})
	require.False(t, nativeTelemetry.Off())

	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9306, "tokA")

	done := make(chan struct{})
	var err error
	go func() {
		defer close(done)
		_, _, err = forwardNativeGemini(t, svc, account, "gemini-4-neon", false, `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`, WithNativeConversation("b", ""))
	}()
	select {
	case <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("generation blocked on a stalled play endpoint")
	}
}

// Per-account telemetry identity: two account keys get DIFFERENT install
// ids (a pool must never share one "machine"), and the same key twice is
// stable across calls (persisted under the cache dir).
func TestNativeTelemetryPerAccountInstallIdentity(t *testing.T) {
	play := newNativePlayCapture(t)
	cacheDir := nativeTelemetryTestEnv(t, play)

	cfgA1 := nativeTelemetry.BaseConfigFor("acct-a")
	cfgA2 := nativeTelemetry.BaseConfigFor("acct-a")
	cfgB := nativeTelemetry.BaseConfigFor("acct-b")

	require.NotEmpty(t, cfgA1.InstallID)
	require.Equal(t, cfgA1.InstallID, cfgA2.InstallID, "same account key must keep a stable install id")
	require.NotEqual(t, cfgA1.InstallID, cfgB.InstallID, "different accounts must not share an install id")

	// The window-receipt identity follows the uploader's own install:
	// Manager.Account(key) installs it per account.
	upA := nativeTelemetry.Account("acct-a")
	upB := nativeTelemetry.Account("acct-b")
	require.NotNil(t, upA)
	require.NotNil(t, upB)

	// A fresh manager over the SAME cache dir must load the SAME ids: the
	// identity survives restarts, per account.
	m2 := telemetry.NewManager(play.srv.URL+"/log", cacheDir, true, nil)
	require.Equal(t, cfgA1.InstallID, m2.BaseConfigFor("acct-a").InstallID)
	require.Equal(t, cfgB.InstallID, m2.BaseConfigFor("acct-b").InstallID)
}

// A socks5:// account proxy must produce a play client whose egress is the
// proxy: ConfigureTransportProxy wires socks5/socks5h into DialContext,
// which the old tr.Proxy==nil detection missed entirely.
func TestNativeTelemetrySocks5PlayEgress(t *testing.T) {
	// A local socks5-ish server the proxy URL points at; anything that
	// answers proves the egress went through it (we only need the dial to
	// be attempted at the proxy, so a TCP listener suffices).
	li, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	dialed := make(chan struct{}, 1)
	go func() {
		for {
			c, err := li.Accept()
			if err != nil {
				return
			}
			dialed <- struct{}{}
			c.Close()
		}
	}()
	t.Cleanup(func() { _ = li.Close() })

	socksURL := "socks5://" + li.Addr().String()
	hc := nativeTelemetryPlayClient(nil, socksURL)
	require.NotNil(t, hc, "a socks5 proxy URL must produce a per-account play client")
	tr, ok := hc.Transport.(*http.Transport)
	require.True(t, ok)

	// Dial through the transport's DialContext: the socks proxy listener
	// must see the connection attempt.
	dctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := tr.DialContext(dctx, "tcp", "play.googleapis.com:443")
	if conn != nil {
		_ = conn.Close()
	}
	select {
	case <-dialed:
		// Egress went through the socks5 proxy: exactly what the account's
		// generation traffic does.
	case <-time.After(2 * time.Second):
		t.Fatal("socks5 play client did not dial through the proxy")
	}
}
