package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
	"github.com/koval/agymimic/agent"
	"github.com/koval/agymimic/api"
	agyauth "github.com/koval/agymimic/auth"
)

// nativeCall is one request the fake Google received.
type nativeCall struct {
	label string
	token string
	query string
	body  string
}

// nativeFake answers every host a native account calls. A redirecting
// transport sends all of them to it with the original Host kept.
type nativeFake struct {
	srv      *httptest.Server
	mu       sync.Mutex
	calls    []nativeCall
	catalogs map[string]string // access token -> fetchAvailableModels answer
	stream   string            // body of streamGenerateContent (SSE when 200)
	status   int               // HTTP status of streamGenerateContent, 200 when 0
	project  string            // project loadCodeAssist names, none when empty
}

func nativeCallLabel(host, path string) string {
	switch host {
	case "www.googleapis.com":
		return "userinfo"
	case "lh3.googleusercontent.com":
		return "avatar"
	case "aicode.googleapis.com":
		return "fetchConfig"
	}
	_, name, _ := strings.Cut(path, ":")
	return name
}

func newNativeFake(t *testing.T) *nativeFake {
	f := &nativeFake{
		catalogs: map[string]string{},
		project:  "aicode-consumers",
		stream:   "data: {\"response\": {\"candidates\": [{\"content\": {\"role\": \"model\", \"parts\": [{\"text\": \"391\"}]}, \"finishReason\": \"STOP\"}], \"usageMetadata\": {\"promptTokenCount\": 5, \"candidatesTokenCount\": 1}, \"modelVersion\": \"gemini-4-neon\"}, \"traceId\": \"t\"}\r\n\r\n",
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		label := nativeCallLabel(r.Host, r.URL.Path)
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		f.mu.Lock()
		f.calls = append(f.calls, nativeCall{label, token, r.URL.RawQuery, string(body)})
		catalog := f.catalogs[token]
		stream := f.stream
		status := f.status
		f.mu.Unlock()
		switch label {
		case "userinfo":
			fmt.Fprintf(w, `{"email":"%s@example.com","picture":"https://lh3.googleusercontent.com/a/p=s96-c"}`, token)
		case "loadCodeAssist":
			f.mu.Lock()
			project := f.project
			f.mu.Unlock()
			if project == "" {
				_, _ = w.Write([]byte(`{"currentTier":{"id":"standard-tier"}}`))
			} else {
				fmt.Fprintf(w, `{"cloudaicompanionProject":%q,"currentTier":{"id":"free-tier"}}`, project)
			}
		case "fetchAvailableModels":
			if catalog == "" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(catalog))
		case "streamGenerateContent":
			if status != 0 && status != http.StatusOK {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_, _ = w.Write([]byte(stream))
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(stream))
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

type nativeRedirect struct{ target string }

func (rt nativeRedirect) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	out.URL.Scheme = "http"
	out.URL.Host = rt.target
	out.Host = req.URL.Host
	return http.DefaultTransport.RoundTrip(out)
}

// account returns a native account whose client talks to the fake.
func (f *nativeFake) account(t *testing.T, svc *AntigravityNativeGatewayService, id int64, token string) *Account {
	t.Helper()
	account := &Account{
		ID:          id,
		Platform:    PlatformAntigravityNative,
		Status:      StatusActive,
		Schedulable: true,
		Credentials: map[string]any{
			"access_token": token, "refresh_token": "refresh-" + token, "email": token + "@example.com",
		},
	}
	cli := api.New(&agyauth.Tokens{AccessToken: token, RefreshToken: "refresh-" + token, ExpiresAt: time.Now().Add(time.Hour)},
		api.WithHTTPClient(&http.Client{Transport: nativeRedirect{f.srv.Listener.Addr().String()}}))
	fp, err := nativeCredentialFingerprint(account.Credentials)
	require.NoError(t, err)
	svc.clientCache[id] = &nativeCacheEntry{client: cli, credentialFingerprint: fp}
	t.Cleanup(func() { nativeCatalogIndex.Delete(id) })
	return account
}

func (f *nativeFake) snapshot() []nativeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]nativeCall(nil), f.calls...)
}

func (f *nativeFake) find(label, token string) []nativeCall {
	var out []nativeCall
	for _, c := range f.snapshot() {
		if c.label == label && c.token == token {
			out = append(out, c)
		}
	}
	return out
}

// nativeCatalogJSON is a fetchAvailableModels answer offering the given
// families' tiers (with the enums of the roster) plus `extra` raw entries.
func nativeCatalogJSON(families []string, extra string) string {
	models := map[string]any{}
	grouped := map[string]any{}
	for _, id := range families {
		f, _ := agynative.LookupFamily(id)
		var levels []any
		for _, tier := range f.Tiers {
			models[tier.ID] = map[string]any{
				"displayName": tier.DisplayName, "model": tier.ModelEnum, "maxTokens": 1048576,
				"maxOutputTokens": tier.MaxOutputTokens, "thinkingLevel": tier.ThinkingLevel,
			}
			levels = append(levels, map[string]any{"thinkingSuffix": tier.Effort})
		}
		grouped[f.ID] = map[string]any{"displayName": f.DisplayName, "supportedThinkingLevels": levels}
	}
	raw, _ := json.Marshal(map[string]any{"models": models, "groupedModels": grouped})
	if extra == "" {
		return string(raw)
	}
	return strings.Replace(string(raw), `"models":{`, `"models":{`+extra+`,`, 1)
}

var allNativeFamilies = []string{"gemini-4-neon", "gemini-4-hydrogen", "gemini-4-carbon", "claude-opus-5-5", "claude-sonnet-5-5"}

func newNativeTestContext(path string) (*gin.Context, *httptest.ResponseRecorder) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, path, nil)
	return c, rec
}

var nativeVolatile = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|/\d{13}/|"sessionId":"-?\d{1,19}"`)

func scrubNative(b string) string {
	return nativeVolatile.ReplaceAllStringFunc(b, func(m string) string {
		switch {
		case m[0] == '/':
			return "/TS/"
		case m[0] == '"':
			return `"sessionId":"SID"`
		}
		return "UUID"
	})
}

const nativeIdentityJSON = `"<identity>\nYou are Antigravity, a powerful agentic AI assistant designed by the Google Deepmind team.\nYou are working with a USER to solve their task.\nThe USER will send you requests, which you must always prioritize addressing. User requests are enclosed within <USER_REQUEST> tags.\n</identity>"`

// nativeGeminiToolRoundTrip is a Gemini-format request with a client system
// prompt (holding a sentence upstream blocks inside systemInstruction), its
// own generation settings and one tool round trip.
const nativeGeminiToolRoundTrip = `{
  "systemInstruction": {"parts": [{"text": "You are Claude Code. Be brief & <exact>."}]},
  "generationConfig": {"temperature": 0.2, "maxOutputTokens": 5, "thinkingConfig": {"thinkingLevel": "LOW"}},
  "toolConfig": {"functionCallingConfig": {"mode": "ANY"}},
  "tools": [{"functionDeclarations": [{"name": "read_file", "description": "Read a file", "parameters": {"type": "object", "properties": {"path": {"type": "string", "description": "Path"}}, "required": ["path"]}}]}],
  "contents": [
    {"role": "user", "parts": [{"text": "read a.txt"}]},
    {"role": "model", "parts": [{"functionCall": {"name": "read_file", "args": {"path": "a.txt"}, "id": "call_1"}}]},
    {"role": "user", "parts": [{"functionResponse": {"name": "read_file", "id": "call_1", "response": {"output": "hi"}}}]}
  ]
}`

func forwardNativeGemini(t *testing.T, svc *AntigravityNativeGatewayService, account *Account, model string, stream bool, body string, opts ...NativeForwardOption) (*ForwardResult, *httptest.ResponseRecorder, error) {
	t.Helper()
	action := "generateContent"
	if stream {
		action = "streamGenerateContent"
	}
	c, rec := newNativeTestContext("/antigravity-native/v1beta/models/" + model + ":" + action)
	result, err := svc.ForwardGemini(context.Background(), c, account, model, action, stream, []byte(body), false, opts...)
	return result, rec, err
}

// The request goes out as agy's agent envelope (byte for byte, after masking
// ids and times), after the account's start-up sequence and the trajectory's
// ACL; the client's generation settings and toolConfig are not forwarded.
func TestNativeGeminiSendsAgentEnvelope(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9101, "tokA")

	result, rec, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", true, nativeGeminiToolRoundTrip, WithNativeConversation("7", ""))
	require.NoError(t, err)
	require.Equal(t, "gemini-4-neon", result.Model)
	require.Contains(t, rec.Body.String(), "391")

	var labels []string
	for _, c := range f.snapshot() {
		if c.label != "avatar" {
			labels = append(labels, c.label)
		}
	}
	require.Len(t, labels, 15)
	require.ElementsMatch(t, []string{"userinfo", "loadCodeAssist"}, labels[0:2])
	require.ElementsMatch(t, []string{"fetchAdminControls", "fetchUserInfo", "fetchAvailableModels", "retrieveUserQuotaSummary"}, labels[2:6])
	require.Equal(t, "loadCodeAssist", labels[6])
	require.ElementsMatch(t, []string{"userinfo", "listExperiments", "fetchUserInfo"}, labels[7:10])
	require.ElementsMatch(t, []string{"loadCodeAssist", "fetchConfig", "fetchConfig"}, labels[10:13])
	require.Equal(t, []string{"writeTrajectoryAcls", "streamGenerateContent"}, labels[13:])

	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	require.Equal(t, "alt=sse", streams[0].query)
	want := `{"project":"aicode-consumers", "requestId":"agent/UUID/TS/UUID/3", "request":{` +
		`"contents":[{"role":"user", "parts":[{"text":"<system_instructions>\nYou are Claude Code. Be brief & <exact>.\n</system_instructions>"}, {"text":"read a.txt"}]}, ` +
		`{"role":"model", "parts":[{"functionCall":{"id":"call_1", "name":"read_file", "args":{"path":"a.txt"}}, "thoughtSignature":"skip_thought_signature_validator"}]}, ` +
		`{"role":"model", "parts":[{"functionResponse":{"id":"call_1", "name":"read_file", "response":{"output":"hi"}}}]}], ` +
		`"systemInstruction":{"role":"user", "parts":[{"text":` + nativeIdentityJSON + `}]}, ` +
		`"tools":[{"functionDeclarations":[{"name":"read_file", "description":"Read a file", "parameters":{"type":"object", "properties":{"path":{"type":"string", "description":"Path"}}, "required":["path"]}}]}], ` +
		`"labels":{"cascade_id":"UUID", "last_step_index":"2", "model_enum":"MODEL_PLACEHOLDER_M534", "request_id":"UUID-0", "root_cascade_id":"UUID", "trajectory_id":"UUID", "trajectory_source":"CORTEX_TRAJECTORY_SOURCE_CLI", "used_claude":"false", "used_claude_conservative":"false", "used_non_gemini_model":"false"}, ` +
		`"generationConfig":{"maxOutputTokens":262144, "thinkingConfig":{"includeThoughts":true, "thinkingLevel":"LOW"}}, ` +
		`"sessionId":"SID"}, "model":"gemini-4-neon-low", "userAgent":"antigravity", "requestType":"agent"}`
	require.Equal(t, want, scrubNative(streams[0].body))

	acls := f.find("writeTrajectoryAcls", "tokA")
	require.Equal(t, `{"trajectoryId":"`+gjson.Get(streams[0].body, "request.labels.trajectory_id").String()+`"}`, acls[0].body)
}

// The next prompt of the same conversation keeps the trajectory and session,
// advances step and request index, and carries last_execution_id; no second
// bootstrap or ACL is sent.
func TestNativeSecondPromptCarriesLastExecutionID(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9102, "tokA")

	first := `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`
	second := `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]},{"role":"model","parts":[{"text":"391"}]},{"role":"user","parts":[{"text":"And 391/17?"}]}]}`
	_, _, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", false, first, WithNativeConversation("7", ""))
	require.NoError(t, err)
	_, _, err = forwardNativeGemini(t, svc, account, "gemini-4-neon", false, second, WithNativeConversation("7", ""))
	require.NoError(t, err)

	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 2)
	a, b := gjson.Get(streams[0].body, "request"), gjson.Get(streams[1].body, "request")
	require.False(t, a.Get("labels.last_execution_id").Exists())
	require.True(t, b.Get("labels.last_execution_id").Exists())
	require.Contains(t, streams[1].body, `"labels":{"cascade_id":"`+b.Get("labels.cascade_id").String()+`", "last_execution_id":`)
	require.Equal(t, a.Get("labels.trajectory_id").String(), b.Get("labels.trajectory_id").String())
	require.Equal(t, a.Get("sessionId").String(), b.Get("sessionId").String())
	require.Equal(t, "0", a.Get("labels.last_step_index").String())
	require.Equal(t, "2", b.Get("labels.last_step_index").String())
	require.True(t, strings.HasSuffix(b.Get("labels.request_id").String(), "-1"))
	require.Len(t, f.find("writeTrajectoryAcls", "tokA"), 1)
	require.Len(t, f.find("fetchAdminControls", "tokA"), 1)

	// Another client of the same account never shares that trajectory.
	_, _, err = forwardNativeGemini(t, svc, account, "gemini-4-neon", false, first, WithNativeConversation("8", ""))
	require.NoError(t, err)
	streams = f.find("streamGenerateContent", "tokA")
	require.NotEqual(t, a.Get("labels.trajectory_id").String(), gjson.Get(streams[2].body, "request.labels.trajectory_id").String())
}

// Independent conversations under one client session key (a client sending
// one-shot requests with a constant sticky hash) get separate trajectories,
// each with its own ACL; a follow-up turn of one of them, keyed by the
// client's original first user text (system prompt not part of it), stays on
// its trajectory.
func TestNativeConversationKeySeparatesFirstTextsUnderOneSessionKey(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9103, "tokA")
	conv := WithNativeConversation("7", "gemini:1")

	first := `{"systemInstruction":{"parts":[{"text":"Be brief."}]},"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`
	other := `{"systemInstruction":{"parts":[{"text":"Be brief."}]},"contents":[{"role":"user","parts":[{"text":"Name a prime above 100."}]}]}`
	followUp := `{"systemInstruction":{"parts":[{"text":"Be brief."}]},"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]},{"role":"model","parts":[{"text":"391"}]},{"role":"user","parts":[{"text":"And 391/17?"}]}]}`
	for _, body := range []string{first, other, followUp} {
		_, _, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", false, body, conv)
		require.NoError(t, err)
	}

	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 3)
	a, b, c := gjson.Get(streams[0].body, "request"), gjson.Get(streams[1].body, "request"), gjson.Get(streams[2].body, "request")
	require.NotEqual(t, a.Get("labels.trajectory_id").String(), b.Get("labels.trajectory_id").String())
	require.NotEqual(t, a.Get("sessionId").String(), b.Get("sessionId").String())
	require.False(t, b.Get("labels.last_execution_id").Exists())
	require.Equal(t, "0", b.Get("labels.last_step_index").String())

	require.Equal(t, a.Get("labels.trajectory_id").String(), c.Get("labels.trajectory_id").String())
	require.Equal(t, a.Get("sessionId").String(), c.Get("sessionId").String())
	require.True(t, c.Get("labels.last_execution_id").Exists())
	require.Equal(t, "2", c.Get("labels.last_step_index").String())

	acls := f.find("writeTrajectoryAcls", "tokA")
	require.Len(t, acls, 2)
	require.Equal(t, `{"trajectoryId":"`+a.Get("labels.trajectory_id").String()+`"}`, acls[0].body)
	require.Equal(t, `{"trajectoryId":"`+b.Get("labels.trajectory_id").String()+`"}`, acls[1].body)
}

func TestNativeConversationKeyShape(t *testing.T) {
	acct := &nativeAccount{key: "acct"}
	one := json.RawMessage(`[{"role":"user","parts":[{"text":"hello"}]}]`)
	two := json.RawMessage(`[{"role":"user","parts":[{"text":"hello"}]},{"role":"model","parts":[{"text":"hi"}]},{"role":"user","parts":[{"text":"again"}]}]`)
	other := json.RawMessage(`[{"role":"user","parts":[{"text":"bye"}]}]`)
	none := json.RawMessage(`[{"role":"model","parts":[{"text":"x"}]}]`)

	require.Equal(t, acct.conversationKey("k", "s", one), acct.conversationKey("k", "s", two))
	require.NotEqual(t, acct.conversationKey("k", "s", one), acct.conversationKey("k", "s", other))
	require.NotEqual(t, acct.conversationKey("k", "s", one), acct.conversationKey("k", "t", one))
	require.NotEqual(t, acct.conversationKey("k", "s", one), acct.conversationKey("k", "", one))
	require.NotEqual(t, acct.conversationKey("k", "", one), acct.conversationKey("j", "", one))
	require.Equal(t, "", acct.conversationKey("k", "", none))
	require.NotEqual(t, "", acct.conversationKey("k", "s", none))
}

// A non-streaming client gets the upstream stream read whole: agy only sends
// streamGenerateContent.
func TestNativeNonStreamAggregatesUpstreamStream(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	f.stream = "data: {\"response\": {\"candidates\": [{\"content\": {\"role\": \"model\", \"parts\": [{\"text\": \"thinking\", \"thought\": true}]}}]}}\r\n\r\n" +
		"data: {\"response\": {\"candidates\": [{\"content\": {\"role\": \"model\", \"parts\": [{\"text\": \"39\"}]}}]}}\r\n\r\n" +
		"data: {\"response\": {\"candidates\": [{\"content\": {\"role\": \"model\", \"parts\": [{\"text\": \"1\", \"thoughtSignature\": \"c2ln\"}]}, \"finishReason\": \"STOP\"}], \"usageMetadata\": {\"promptTokenCount\": 7, \"candidatesTokenCount\": 2}, \"modelVersion\": \"gemini-4-neon\"}}\r\n\r\n"
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9103, "tokA")

	result, rec, err := forwardNativeGemini(t, svc, account, "gemini-4-neon-high", false, `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`)
	require.NoError(t, err)
	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	require.Equal(t, "alt=sse", streams[0].query)
	require.Empty(t, f.find("generateContent", "tokA"))

	out := rec.Body.String()
	require.True(t, strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json"))
	require.Equal(t, `[{"text":"thinking","thought":true},{"text":"391","thoughtSignature":"c2ln"}]`, gjson.Get(out, "candidates.0.content.parts").Raw)
	require.Equal(t, "STOP", gjson.Get(out, "candidates.0.finishReason").String())
	require.Equal(t, 7, result.Usage.InputTokens)
	require.Equal(t, 2, result.Usage.OutputTokens)
}

// Concurrent first requests of one account run its start-up sequence once,
// and every generation waits for it.
func TestNativeBootstrapOncePerAccountUnderConcurrency(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9104, "tokA")

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := fmt.Sprintf(`{"contents":[{"role":"user","parts":[{"text":"q%d"}]}]}`, i)
			c, _ := newNativeTestContext("/antigravity-native/v1beta/models/gemini-4-carbon:generateContent")
			if _, err := svc.ForwardGemini(context.Background(), c, account, "gemini-4-carbon", "generateContent", false, []byte(body), false); err != nil {
				t.Errorf("forward: %v", err)
			}
		}()
	}
	wg.Wait()
	require.Len(t, f.find("fetchAdminControls", "tokA"), 1)
	require.Len(t, f.find("fetchAvailableModels", "tokA"), 1)
	require.Len(t, f.find("streamGenerateContent", "tokA"), 8)
	require.Len(t, f.find("writeTrajectoryAcls", "tokA"), 8, "eight one-off conversations, eight trajectories")
	calls := f.snapshot()
	lastBootstrap, firstStream := -1, len(calls)
	for i, c := range calls {
		switch c.label {
		case "fetchConfig":
			lastBootstrap = i
		case "streamGenerateContent":
			firstStream = min(firstStream, i)
		}
	}
	require.Less(t, lastBootstrap, firstStream, "a generation went out before the start-up sequence finished")
}

// An account whose catalog lacks the model is excluded at scheduling time and,
// when dispatched anyway, fails over without contacting the stream endpoint.
func TestNativeCatalogExcludesAccountsWithoutTheModel(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokB"] = nativeCatalogJSON([]string{"gemini-4-hydrogen"}, `"gemini-4-neon-disabled":{"model":"MODEL_PLACEHOLDER_M536","maxOutputTokens":262144}`)
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9105, "tokB")

	// Unknown catalog: no exclusion yet.
	require.True(t, nativeAccountMayServe(account, "gemini-4-neon"))

	_, _, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", true, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
	var failover *UpstreamFailoverError
	require.True(t, errors.As(err, &failover), "err = %v", err)
	require.Equal(t, FailoverKindModelUnavailable, failover.Kind)
	require.Equal(t, http.StatusNotFound, failover.StatusCode)
	require.Empty(t, f.find("streamGenerateContent", "tokB"))
	require.True(t, svc.modelAvailability.isUnavailable(account.ID, "gemini-4-neon-medium", time.Now()))

	gw := &GatewayService{}
	for model, want := range map[string]bool{
		"gemini-4-neon": false, "gemini-4-neon-high": false, "claude-opus-5-5": false,
		"gemini-4-hydrogen": true, "gemini-4-hydrogen-xhigh": true,
	} {
		require.Equal(t, want, nativeAccountMayServe(account, model), model)
		require.Equal(t, want, gw.isAccountSchedulableForModelSelection(context.Background(), account, model), model)
	}

	// The model the catalog offers goes out.
	_, _, err = forwardNativeGemini(t, svc, account, "gemini-4-hydrogen", true, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
	require.NoError(t, err)
	require.Len(t, f.find("streamGenerateContent", "tokB"), 1)
}

// A request that fails over to another account continues there with that
// account's own bootstrap and conversation state.
func TestNativeFailoverUsesTheOtherAccountsState(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	f.catalogs["tokC"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	a := f.account(t, svc, 9106, "tokA")
	c := f.account(t, svc, 9107, "tokC")

	body := `{"contents":[{"role":"user","parts":[{"text":"What is 17*23?"}]}]}`
	for _, account := range []*Account{a, c} {
		_, _, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", true, body, WithNativeConversation("7", ""))
		require.NoError(t, err)
	}
	ea := gjson.Get(f.find("streamGenerateContent", "tokA")[0].body, "request")
	ec := gjson.Get(f.find("streamGenerateContent", "tokC")[0].body, "request")
	for _, path := range []string{"labels.cascade_id", "labels.trajectory_id", "sessionId"} {
		require.NotEqual(t, ea.Get(path).String(), ec.Get(path).String(), path)
	}
	require.Equal(t, "0", ec.Get("labels.last_step_index").String())
	require.Len(t, f.find("fetchAdminControls", "tokA"), 1)
	require.Len(t, f.find("fetchAdminControls", "tokC"), 1)
	require.Len(t, f.find("writeTrajectoryAcls", "tokC"), 1)
}

// A model this platform no longer serves gets a local 404 in the client's
// shape and nothing is sent upstream.
func TestNativeRemovedModelGetsLocal404(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9108, "tokA")

	for _, model := range []string{"gemini-3.8-flash", "gemini-4-argon-high", "gpt-oss-120b-medium"} {
		_, rec, err := forwardNativeGemini(t, svc, account, model, false, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
		require.Error(t, err)
		require.Equal(t, http.StatusNotFound, rec.Code, model)
		require.Equal(t, "NOT_FOUND", gjson.Get(rec.Body.String(), "error.status").String())
		require.Contains(t, gjson.Get(rec.Body.String(), "error.message").String(), "gemini-4-neon")
	}

	// A stale custom mapping pointing at a retired model is answered the same
	// way, in the Anthropic shape on the Claude route.
	account.Credentials["model_mapping"] = map[string]any{"old-opus": "claude-opus-4-6-thinking"}
	c, rec := newNativeTestContext("/antigravity-native/v1/messages")
	_, err := svc.Forward(context.Background(), c, account, []byte(`{"model":"old-opus","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`), false)
	require.Error(t, err)
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, "not_found_error", gjson.Get(rec.Body.String(), "error.type").String())
	require.Empty(t, f.snapshot(), "a removed model reached upstream")
}

// An Anthropic request for a Claude family with a tool result in its current
// turn goes out as the same agent envelope: tool_use as a signed-by-sentinel
// functionCall, the tool result as a model turn, the system prompt in the first
// user turn and the effort's tier.
func TestNativeClaudeSendsAgentEnvelope(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, NewSettingService(&antigravitySettingRepoStub{}, nil), nil, nil)
	account := f.account(t, svc, 9109, "tokA")

	body := `{"model":"claude-sonnet-5-5","max_tokens":1024,"stream":false,
	  "system":"You are Claude Code.",
	  "metadata":{"user_id":"user_x_session_1"},
	  "thinking":{"type":"enabled","budget_tokens":2048},
	  "temperature":0.5,
	  "tools":[{"name":"read_file","description":"Read a file","input_schema":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}],
	  "messages":[
	    {"role":"user","content":"read a.txt"},
	    {"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"read_file","input":{"path":"a.txt"}}]},
	    {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"hi"}]}
	  ]}`
	c, rec := newNativeTestContext("/antigravity-native/v1/messages")
	result, err := svc.Forward(context.Background(), c, account, []byte(body), false, WithNativeConversation("7", ""))
	require.NoError(t, err)
	require.Equal(t, "claude-sonnet-5-5-low", result.UpstreamModel)
	require.Contains(t, rec.Body.String(), "391")

	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	want := `{"project":"aicode-consumers", "requestId":"agent/UUID/TS/UUID/3", "request":{` +
		`"contents":[{"role":"user", "parts":[{"text":"<system_instructions>\nYou are Claude Code.\n</system_instructions>"}, {"text":"read a.txt"}]}, ` +
		`{"role":"model", "parts":[{"functionCall":{"id":"toolu_1", "name":"read_file", "args":{"path":"a.txt"}}, "thoughtSignature":"skip_thought_signature_validator"}]}, ` +
		`{"role":"model", "parts":[{"functionResponse":{"id":"toolu_1", "name":"read_file", "response":{"result":"hi"}}}]}], ` +
		`"systemInstruction":{"role":"user", "parts":[{"text":` + nativeIdentityJSON + `}]}, ` +
		`"tools":[{"functionDeclarations":[{"name":"read_file", "description":"Read a file", "parameters":{"type":"object", "properties":{"path":{"type":"string"}}, "required":["path"]}}]}], ` +
		`"labels":{"cascade_id":"UUID", "last_step_index":"2", "model_enum":"MODEL_PLACEHOLDER_M403", "request_id":"UUID-0", "root_cascade_id":"UUID", "trajectory_id":"UUID", "trajectory_source":"CORTEX_TRAJECTORY_SOURCE_CLI", "used_claude":"true", "used_claude_conservative":"true", "used_non_gemini_model":"true"}, ` +
		`"generationConfig":{"maxOutputTokens":128000, "thinkingConfig":{"includeThoughts":true, "thinkingLevel":"LOW"}}, ` +
		`"sessionId":"SID"}, "model":"claude-sonnet-5-5-low", "userAgent":"antigravity", "requestType":"agent"}`
	require.Equal(t, want, scrubNative(streams[0].body))
	require.Len(t, f.find("writeTrajectoryAcls", "tokA"), 1)
}

// Text the gateway injects into the system prompt (the MCP tool instructions)
// moves into the first user turn with the client's prompt; a request already
// in agy's shape is left as it is.
func TestNativeSystemReshapeCoversInjectedTextAndIsIdempotent(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9112, "tokA")

	withMcp := `{"systemInstruction":{"parts":[{"text":"client prompt"}]},
	  "tools":[{"functionDeclarations":[{"name":"mcp__files_read","description":"read","parameters":{"type":"object","properties":{}}}]}],
	  "contents":[{"role":"user","parts":[{"text":"hi"}]}]}`
	_, _, err := forwardNativeGemini(t, svc, account, "gemini-4-neon", true, withMcp)
	require.NoError(t, err)
	env := gjson.Get(f.find("streamGenerateContent", "tokA")[0].body, "request")
	require.Equal(t, `[{"text":`+nativeIdentityJSON+`}]`, env.Get("systemInstruction.parts").Raw)
	first := env.Get("contents.0.parts.0.text").String()
	require.True(t, strings.HasPrefix(first, "<system_instructions>\n"+singleNameInstructionsStartMarker), first)
	require.True(t, strings.HasSuffix(first, "\nclient prompt\n</system_instructions>"), first)
	require.Equal(t, "hi", env.Get("contents.0.parts.1.text").String())

	shaped := `{"systemInstruction":{"parts":[{"text":` + nativeIdentityJSON + `}]},
	  "contents":[{"role":"user","parts":[{"text":"<system_instructions>\nS\n</system_instructions>"},{"text":"hi"}]}]}`
	_, _, err = forwardNativeGemini(t, svc, account, "gemini-4-neon", true, shaped)
	require.NoError(t, err)
	env = gjson.Get(f.find("streamGenerateContent", "tokA")[1].body, "request")
	require.Equal(t, `[{"role":"user", "parts":[{"text":"<system_instructions>\nS\n</system_instructions>"}, {"text":"hi"}]}]`, env.Get("contents").Raw)
	require.Equal(t, `[{"text":`+nativeIdentityJSON+`}]`, env.Get("systemInstruction.parts").Raw)
}

func TestAggregateNativeStream(t *testing.T) {
	t.Run("error event", func(t *testing.T) {
		raw, err := aggregateNativeStream(strings.NewReader("data: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n"))
		require.NoError(t, err)
		require.True(t, isUpstreamRateLimitPayload(raw))
	})
	t.Run("empty stream", func(t *testing.T) {
		raw, err := aggregateNativeStream(strings.NewReader(": keep-alive\n\n"))
		require.NoError(t, err)
		require.Empty(t, raw)
	})
	t.Run("function call and text", func(t *testing.T) {
		raw, err := aggregateNativeStream(strings.NewReader(
			"data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"a\"},{\"text\":\"b\"}]}}]}}\n\n" +
				"data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"f\",\"args\":{\"n\":12345678901234567}},\"thoughtSignature\":\"s\"}]},\"finishReason\":\"STOP\"}]}}\n\n"))
		require.NoError(t, err)
		require.Equal(t, `[{"text":"ab"},{"functionCall":{"args":{"n":12345678901234567},"name":"f"},"thoughtSignature":"s"}]`, gjson.GetBytes(raw, "response.candidates.0.content.parts").Raw)
		require.Equal(t, "STOP", gjson.GetBytes(raw, "response.candidates.0.finishReason").String())
	})
}

// A client that sends its own v1internal envelope keeps it as before: the
// gateway's usual preprocessing, then no agent envelope and no ACL.
func TestNativePrebuiltEnvelopePassesThrough(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9110, "tokA")

	body := `{"project":"p","model":"gemini-4-neon-high","userAgent":"antigravity","requestId":"agent-1","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}}`
	_, _, err := forwardNativeGemini(t, svc, account, "gemini-4-neon-high", true, body)
	require.NoError(t, err)
	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	preprocessed, _, err := preprocessNativeBody([]byte(body), true, defaultMcpAggregatorName, McpDiscoveryModeBoth, ToolCallModeSingleName)
	require.NoError(t, err)
	require.Equal(t, string(preprocessed), streams[0].body)
	require.Empty(t, f.find("writeTrajectoryAcls", "tokA"))
}

// While an account's catalog cannot be loaded, the static roster stands in.
func TestNativeUnknownCatalogUsesStaticRoster(t *testing.T) {
	f := newNativeFake(t)
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9111, "tokA") // the fake answers 500 to fetchAvailableModels

	_, _, err := forwardNativeGemini(t, svc, account, "claude-opus-5-5-high", true, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
	require.NoError(t, err)
	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	require.Equal(t, "MODEL_PLACEHOLDER_M402", gjson.Get(streams[0].body, "request.labels.model_enum").String())
	require.Equal(t, `{"maxOutputTokens":128000, "thinkingConfig":{"includeThoughts":true, "thinkingLevel":"HIGH"}}`, gjson.Get(streams[0].body, "request.generationConfig").Raw)
	require.Equal(t, "true", gjson.Get(streams[0].body, "request.labels.used_claude").String())
	require.True(t, nativeAccountMayServe(account, "gemini-4-neon"))
	_ = agent.ConsumerProject
}

// Generations carry the project the bootstrap loadCodeAssist named; when it
// names none, the stored onboarding project stands in, but never agymimic's
// discovery fallback.
func TestNativeEnvelopeProject(t *testing.T) {
	for _, tc := range []struct{ named, stored, want string }{
		{"aicode-consumers", "my-project", "aicode-consumers"},
		{"", "my-project", "my-project"},
		{"", nativeDiscoveryFallbackProject, agent.ConsumerProject},
		{"", "", agent.ConsumerProject},
	} {
		f := newNativeFake(t)
		f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
		f.mu.Lock()
		f.project = tc.named
		f.mu.Unlock()
		svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
		account := f.account(t, svc, 9113, "tokA")
		account.Credentials["project_id"] = tc.stored
		fp, err := nativeCredentialFingerprint(account.Credentials)
		require.NoError(t, err)
		svc.clientCache[account.ID].credentialFingerprint = fp
		_, _, err = forwardNativeGemini(t, svc, account, "gemini-4-neon", true, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`)
		require.NoError(t, err)
		require.Equal(t, tc.want, gjson.Get(f.find("streamGenerateContent", "tokA")[0].body, "project").String(), "%+v", tc)
	}
}
