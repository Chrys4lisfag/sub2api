package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/koval/agymimic/agent"
	"github.com/koval/agymimic/fingerprint"
)

// Release gate of the antigravity_native agent wire: the real forwarding entry
// points the HTTP handlers call (ForwardGemini for /v1beta, Forward for
// /v1/messages), with everything after scheduling (model resolution, account
// start-up calls, catalog, ACL, envelope, stream reading, non-stream
// aggregation) against the real Google endpoint, for one native account.
//
// Gated on SUB2API_AGY_LIVE_CREDENTIALS_FILE, a JSON file
// {"refresh_token": "...", "email": "...", "project_id": "..."} (project_id
// optional). Optional:
//
//   - SUB2API_AGY_LIVE_PROXY_URL: the account's proxy (e.g. mitmdump at
//     http://127.0.0.1:18080 to capture the account's traffic). Token refresh
//     and the agy release check use the process environment's proxy, as in
//     production.
//   - SUB2API_AGY_LIVE_CASES: comma-separated subset of retired, neon,
//     second, carbon, claude (default all; second needs neon). Generations:
//     neon, second, carbon and claude one each; retired sends nothing.
//
// Logs only model, HTTP status, wire model and a short answer excerpt.
func TestNativeLiveGate(t *testing.T) {
	credFile := os.Getenv("SUB2API_AGY_LIVE_CREDENTIALS_FILE")
	if credFile == "" {
		t.Skip("skipping live test: SUB2API_AGY_LIVE_CREDENTIALS_FILE environment variable is not set")
	}
	data, err := os.ReadFile(credFile)
	require.NoError(t, err, "failed to read live credentials file")
	var creds struct {
		RefreshToken string `json:"refresh_token"`
		Email        string `json:"email"`
		ProjectID    string `json:"project_id"`
	}
	require.NoError(t, json.Unmarshal(data, &creds), "failed to parse live credentials JSON")
	require.NotEmpty(t, creds.RefreshToken, "credentials refresh_token missing")
	require.NotEmpty(t, creds.Email, "credentials email missing")

	selected := liveSelectedCases(os.Getenv("SUB2API_AGY_LIVE_CASES"))
	if selected["second"] && !selected["neon"] {
		t.Fatal("case second continues the conversation of case neon; select both")
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	// The process-wide agy identity, as cmd/server installs it.
	refresher := fingerprint.Install(ctx, fingerprint.Options{CacheDir: t.TempDir()})
	t.Cleanup(refresher.Stop)

	account := &Account{
		ID:          1,
		Name:        "live",
		Platform:    PlatformAntigravityNative,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"refresh_token": creds.RefreshToken, "email": creds.Email},
	}
	if creds.ProjectID != "" {
		account.Credentials["project_id"] = creds.ProjectID
	}
	var proxies ProxyRepository
	if raw := os.Getenv("SUB2API_AGY_LIVE_PROXY_URL"); raw != "" {
		p, err := liveProxy(raw)
		require.NoError(t, err)
		proxies = liveProxyRepo{p: p}
		account.ProxyID = &p.ID
	}
	svc := NewAntigravityNativeGatewayService(nil, proxies, nil, NewSettingService(&antigravitySettingRepoStub{}, nil), nil, nil)

	// Watch the account's own HTTP client: every call it makes is recorded,
	// and a generation whose systemInstruction is not agy's identity alone is
	// refused before it leaves (upstream answers such prompts with 429).
	cli, err := svc.getClient(ctx, account)
	require.NoError(t, err)
	watch := &liveWatch{inner: cli.HTTPClient().Transport}
	cli.HTTPClient().Transport = watch

	run := func(name string, fn func(t *testing.T)) {
		if selected[name] {
			t.Run(name, fn)
		}
	}

	run("retired", func(t *testing.T) {
		before := len(watch.snapshot())
		c, rec := newNativeTestContext("/antigravity-native/v1beta/models/gemini-3.8-flash:generateContent")
		_, err := svc.ForwardGemini(liveCaseContext(t, ctx), c, account, "gemini-3.8-flash", "generateContent", false, []byte(liveNeonPrompt), false,
			WithNativeConversation("live", ""))
		require.Error(t, err)
		t.Logf("model=gemini-3.8-flash status=%d wire=- answer=%q", rec.Code, liveExcerpt(gjson.Get(rec.Body.String(), "error.status").String()))
		require.Equal(t, http.StatusNotFound, rec.Code)
		require.Equal(t, int64(404), gjson.Get(rec.Body.String(), "error.code").Int())
		require.Equal(t, "NOT_FOUND", gjson.Get(rec.Body.String(), "error.status").String())
		require.Len(t, watch.snapshot(), before, "a retired model must not reach upstream")
	})

	var first gjson.Result
	run("neon", func(t *testing.T) {
		before := len(watch.snapshot())
		c, rec := newNativeTestContext("/antigravity-native/v1beta/models/gemini-4-neon:generateContent")
		_, err := svc.ForwardGemini(liveCaseContext(t, ctx), c, account, "gemini-4-neon", "generateContent", false, []byte(liveNeonPrompt), false,
			WithNativeConversation("live", ""))
		env := watch.lastGeneration(before)
		answer := liveGeminiAnswer(rec.Body.Bytes(), false)
		t.Logf("model=gemini-4-neon status=%d wire=%s answer=%q", rec.Code, env.Get("model").String(), liveExcerpt(answer))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "gemini-4-neon-medium", env.Get("model").String())
		require.Contains(t, answer, "391")

		calls := watch.labels(before)
		if before == 0 {
			// A fresh account: agy's start-up calls, then the ACL, then the stream.
			require.Equal(t, []string{"writeTrajectoryAcls", "streamGenerateContent"}, calls[len(calls)-2:], "calls: %v", calls)
			require.Subset(t, calls, []string{
				"userinfo", "loadCodeAssist", "fetchAdminControls", "fetchUserInfo",
				"fetchAvailableModels", "retrieveUserQuotaSummary", "listExperiments", "fetchConfig",
			})
		}
		acls := watch.bodies(before, "writeTrajectoryAcls")
		require.Len(t, acls, 1)
		require.Equal(t, `{"trajectoryId":"`+env.Get("request.labels.trajectory_id").String()+`"}`, acls[0])
		require.Equal(t, "0", env.Get("request.labels.last_step_index").String())
		require.False(t, env.Get("request.labels.last_execution_id").Exists())
		first = env
	})

	run("second", func(t *testing.T) {
		require.True(t, first.Exists(), "case neon did not run")
		before := len(watch.snapshot())
		c, rec := newNativeTestContext("/antigravity-native/v1beta/models/gemini-4-neon:generateContent")
		_, err := svc.ForwardGemini(liveCaseContext(t, ctx), c, account, "gemini-4-neon", "generateContent", false, []byte(liveSecondPrompt), false,
			WithNativeConversation("live", ""))
		env := watch.lastGeneration(before)
		answer := liveGeminiAnswer(rec.Body.Bytes(), false)
		t.Logf("model=gemini-4-neon status=%d wire=%s answer=%q", rec.Code, env.Get("model").String(), liveExcerpt(answer))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Contains(t, answer, "400")

		require.Equal(t, []string{"streamGenerateContent"}, watch.labels(before), "no second start-up or ACL")
		require.True(t, env.Get("request.labels.last_execution_id").Exists())
		for _, path := range []string{"request.labels.cascade_id", "request.labels.trajectory_id", "request.sessionId"} {
			require.Equal(t, first.Get(path).String(), env.Get(path).String(), path)
		}
		require.Equal(t, "2", env.Get("request.labels.last_step_index").String())
		require.True(t, strings.HasSuffix(env.Get("request.labels.request_id").String(), "-1"))
	})

	run("carbon", func(t *testing.T) {
		before := len(watch.snapshot())
		c, rec := newNativeTestContext("/antigravity-native/v1beta/models/gemini-4-carbon:streamGenerateContent")
		_, err := svc.ForwardGemini(liveCaseContext(t, ctx), c, account, "gemini-4-carbon", "streamGenerateContent", true, []byte(liveCarbonPrompt), false,
			WithNativeConversation("live-carbon", ""))
		env := watch.lastGeneration(before)
		answer := liveGeminiAnswer(rec.Body.Bytes(), true)
		t.Logf("model=gemini-4-carbon status=%d wire=%s answer=%q", rec.Code, env.Get("model").String(), liveExcerpt(answer))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "gemini-4-carbon-low", env.Get("model").String())
		require.Contains(t, answer, "391")
		require.Equal(t, "<system_instructions>\nYou are Claude Code. Answer briefly.\n</system_instructions>",
			env.Get("request.contents.0.parts.0.text").String())
		require.Len(t, watch.bodies(before, "writeTrajectoryAcls"), 1, "a new conversation gets its own ACL")
	})

	run("claude", func(t *testing.T) {
		before := len(watch.snapshot())
		c, rec := newNativeTestContext("/antigravity-native/v1/messages")
		result, err := svc.Forward(liveCaseContext(t, ctx), c, account, []byte(liveClaudeToolResult), false, WithNativeConversation("live-claude", ""))
		env := watch.lastGeneration(before)
		var answer strings.Builder
		for _, block := range gjson.Get(rec.Body.String(), "content").Array() {
			if block.Get("type").String() == "text" {
				answer.WriteString(block.Get("text").String())
			}
		}
		t.Logf("model=claude-sonnet-5-5 status=%d wire=%s answer=%q", rec.Code, env.Get("model").String(), liveExcerpt(answer.String()))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "claude-sonnet-5-5-low", result.UpstreamModel)
		require.Contains(t, answer.String(), "4721")
		turns := env.Get("request.contents").Array()
		require.Len(t, turns, 3)
		require.Equal(t, agent.SkipSignature, turns[1].Get("parts.0.thoughtSignature").String())
		require.Equal(t, "model", turns[2].Get("role").String())
		require.True(t, turns[2].Get("parts.0.functionResponse").Exists())
		require.Equal(t, "true", env.Get("request.labels.used_claude").String())
	})
}

const (
	liveNeonPrompt   = `{"contents":[{"role":"user","parts":[{"text":"What is 17*23? Reply with only the number."}]}]}`
	liveSecondPrompt = `{"contents":[{"role":"user","parts":[{"text":"What is 17*23? Reply with only the number."}]},` +
		`{"role":"model","parts":[{"text":"391"}]},` +
		`{"role":"user","parts":[{"text":"Add 9 to that. Reply with only the number."}]}]}`
	liveCarbonPrompt = `{"systemInstruction":{"parts":[{"text":"You are Claude Code. Answer briefly."}]},` +
		`"generationConfig":{"thinkingConfig":{"thinkingLevel":"LOW"}},` +
		`"contents":[{"role":"user","parts":[{"text":"What is 17*23? Reply with only the number."}]}]}`
	liveClaudeToolResult = `{"model":"claude-sonnet-5-5","max_tokens":2048,"stream":false,
	  "thinking":{"type":"enabled","budget_tokens":2048},
	  "tools":[{"name":"read_file","description":"Read a text file and return its contents","input_schema":{"type":"object","properties":{"path":{"type":"string","description":"File path"}},"required":["path"]}}],
	  "messages":[
	    {"role":"user","content":"Read secret.txt with the read_file tool and tell me the number written in it."},
	    {"role":"assistant","content":[{"type":"tool_use","id":"toolu_live_1","name":"read_file","input":{"path":"secret.txt"}}]},
	    {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_live_1","content":"The number is 4721."}]}
	  ]}`
)

func liveSelectedCases(raw string) map[string]bool {
	all := []string{"retired", "neon", "second", "carbon", "claude"}
	out := map[string]bool{}
	if strings.TrimSpace(raw) == "" {
		for _, c := range all {
			out[c] = true
		}
		return out
	}
	for _, c := range strings.Split(raw, ",") {
		out[strings.TrimSpace(c)] = true
	}
	return out
}

func liveCaseContext(t *testing.T, parent context.Context) context.Context {
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func liveProxy(raw string) (*Proxy, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse SUB2API_AGY_LIVE_PROXY_URL: %w", err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		return nil, fmt.Errorf("SUB2API_AGY_LIVE_PROXY_URL needs a port")
	}
	p := &Proxy{ID: 1, Protocol: u.Scheme, Host: u.Hostname(), Port: port, Status: "active"}
	if u.User != nil {
		p.Username = u.User.Username()
		p.Password, _ = u.User.Password()
	}
	return p, nil
}

// liveProxyRepo serves the one proxy of the live account.
type liveProxyRepo struct {
	ProxyRepository
	p *Proxy
}

func (r liveProxyRepo) GetByID(_ context.Context, id int64) (*Proxy, error) {
	if id != r.p.ID {
		return nil, errors.New("no such proxy")
	}
	return r.p, nil
}

// liveWatch records the requests of the account's HTTP client and refuses a
// generation whose envelope fails liveEnvelopeCheck.
type liveWatch struct {
	inner http.RoundTripper
	mu    sync.Mutex
	calls []nativeCall
}

func (w *liveWatch) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		var err error
		if body, err = io.ReadAll(req.Body); err != nil {
			return nil, err
		}
		_ = req.Body.Close()
	}
	label := nativeCallLabel(req.URL.Host, req.URL.Path)
	if label == "streamGenerateContent" {
		if err := liveEnvelopeCheck(body); err != nil {
			return nil, fmt.Errorf("live gate refused to send the generation: %w", err)
		}
	}
	w.mu.Lock()
	w.calls = append(w.calls, nativeCall{label: label, query: req.URL.RawQuery, body: string(body)})
	w.mu.Unlock()
	out := req.Clone(req.Context())
	if req.Body != nil {
		out.Body = io.NopCloser(bytes.NewReader(body))
		out.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	}
	return w.inner.RoundTrip(out)
}

func (w *liveWatch) snapshot() []nativeCall {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]nativeCall(nil), w.calls...)
}

func (w *liveWatch) labels(from int) []string {
	var out []string
	for _, c := range w.snapshot()[from:] {
		if c.label != "avatar" {
			out = append(out, c.label)
		}
	}
	return out
}

func (w *liveWatch) bodies(from int, label string) []string {
	var out []string
	for _, c := range w.snapshot()[from:] {
		if c.label == label {
			out = append(out, c.body)
		}
	}
	return out
}

// lastGeneration is the last envelope sent since call index from.
func (w *liveWatch) lastGeneration(from int) gjson.Result {
	gens := w.bodies(from, "streamGenerateContent")
	if len(gens) == 0 {
		return gjson.Result{}
	}
	return gjson.Parse(gens[len(gens)-1])
}

// liveEnvelopeCheck accepts an agent envelope whose systemInstruction is
// agy's identity block alone.
func liveEnvelopeCheck(body []byte) error {
	if !gjson.ValidBytes(body) {
		return errors.New("envelope is not JSON")
	}
	env := gjson.ParseBytes(body)
	if env.Get("requestType").String() != "agent" {
		return errors.New("not an agent envelope")
	}
	parts := env.Get("request.systemInstruction.parts").Array()
	if len(parts) != 1 || parts[0].Get("text").String() != agent.Identity || len(parts[0].Map()) != 1 {
		return errors.New("systemInstruction is not agy's identity block alone")
	}
	return nil
}

// liveGeminiAnswer is the answer text (thoughts left out) of a Gemini
// response body or SSE stream.
func liveGeminiAnswer(body []byte, stream bool) string {
	var out strings.Builder
	collect := func(resp gjson.Result) {
		for _, p := range resp.Get("candidates.0.content.parts").Array() {
			if !p.Get("thought").Bool() {
				out.WriteString(p.Get("text").String())
			}
		}
	}
	if !stream {
		collect(gjson.ParseBytes(body))
		return out.String()
	}
	for _, line := range strings.Split(string(body), "\n") {
		if payload, ok := strings.CutPrefix(strings.TrimSpace(line), "data:"); ok {
			collect(gjson.Parse(strings.TrimSpace(payload)))
		}
	}
	return out.String()
}

func liveExcerpt(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 60 {
		return string(r[:60]) + "…"
	}
	return s
}

// The live gate's request bodies, sent to a fake Google: every generation
// passes the gate's own envelope check (the client system prompt left
// systemInstruction), on the wire models the live cases expect. Run this
// before spending live generations.
func TestNativeLiveGateBodiesOffline(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, NewSettingService(&antigravitySettingRepoStub{}, nil), nil, nil)
	account := f.account(t, svc, 9190, "tokA")

	cases := []struct {
		model, body, scope string
		stream             bool
	}{
		{"gemini-4-neon", liveNeonPrompt, "live", false},
		{"gemini-4-neon", liveSecondPrompt, "live", false},
		{"gemini-4-carbon", liveCarbonPrompt, "live-carbon", true},
	}
	for _, tc := range cases {
		_, rec, err := forwardNativeGemini(t, svc, account, tc.model, tc.stream, tc.body, WithNativeConversation(tc.scope, ""))
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, rec.Code)
	}
	c, rec := newNativeTestContext("/antigravity-native/v1/messages")
	_, err := svc.Forward(context.Background(), c, account, []byte(liveClaudeToolResult), false, WithNativeConversation("live-claude", ""))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rec.Code)

	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 4)
	for i, want := range []string{"gemini-4-neon-medium", "gemini-4-neon-medium", "gemini-4-carbon-low", "claude-sonnet-5-5-low"} {
		require.NoError(t, liveEnvelopeCheck([]byte(streams[i].body)), "generation %d", i)
		require.Equal(t, want, gjson.Get(streams[i].body, "model").String())
	}
	require.Equal(t, "<system_instructions>\nYou are Claude Code. Answer briefly.\n</system_instructions>",
		gjson.Get(streams[2].body, "request.contents.0.parts.0.text").String())
	require.Equal(t, "LOW", gjson.Get(streams[2].body, "request.generationConfig.thinkingConfig.thinkingLevel").String())
	require.True(t, gjson.Get(streams[1].body, "request.labels.last_execution_id").Exists())
	require.Len(t, f.find("writeTrajectoryAcls", "tokA"), 3)

	// The check itself refuses a client prompt in systemInstruction.
	bad := strings.Replace(streams[2].body, `"systemInstruction":{"role":"user", "parts":[{"text":`,
		`"systemInstruction":{"role":"user", "parts":[{"text":"You are Claude Code."}, {"text":`, 1)
	require.Error(t, liveEnvelopeCheck([]byte(bad)))
}
