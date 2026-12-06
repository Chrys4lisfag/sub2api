package service

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// runNativeAccountTest drives the admin "Test Account Connection" path for a
// native account and returns the SSE events the dialog receives.
func runNativeAccountTest(t *testing.T, svc *AntigravityNativeGatewayService, account *Account, model string) ([]TestEvent, string, error) {
	t.Helper()
	tester := &AccountTestService{antigravityNativeGatewayService: svc}
	c, rec := newNativeTestContext("/api/v1/admin/accounts/1/test")
	err := tester.routeAntigravityTest(c, account, model, "")
	var events []TestEvent
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		payload, ok := strings.CutPrefix(strings.TrimSpace(line), "data: ")
		if !ok {
			continue
		}
		var ev TestEvent
		require.NoError(t, json.Unmarshal([]byte(payload), &ev))
		events = append(events, ev)
	}
	return events, rec.Body.String(), err
}

// requireNativeTestFailure asserts the dialog got test_start, then one error
// event with want and no success.
func requireNativeTestFailure(t *testing.T, events []TestEvent, body string, err error, want string) {
	t.Helper()
	require.Error(t, err)
	require.Len(t, events, 2, body)
	require.Equal(t, "test_start", events[0].Type)
	require.Equal(t, "error", events[1].Type)
	require.Equal(t, want, events[1].Error)
	_, errMsg := parseTestSSEOutput(body)
	require.Equal(t, want, errMsg, "scheduled tests must record the failure")
}

const nativeNotFoundBody = `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`

// The test goes out like client traffic: the account's start-up sequence,
// its catalog's SKU and the agent envelope with the dialog's prompt; the
// answer text is shown and the test succeeds.
func TestNativeAccountTestSucceedsWithAnswerText(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokA"] = nativeCatalogJSON(allNativeFamilies, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9301, "tokA")

	events, body, err := runNativeAccountTest(t, svc, account, "gemini-4-hydrogen")
	require.NoError(t, err)
	require.Equal(t, []TestEvent{
		{Type: "test_start", Model: "gemini-4-hydrogen"},
		{Type: "content", Text: "391"},
		{Type: "test_complete", Success: true},
	}, events, body)

	require.Len(t, f.find("fetchAvailableModels", "tokA"), 1)
	streams := f.find("streamGenerateContent", "tokA")
	require.Len(t, streams, 1)
	require.Equal(t, "agent", gjson.Get(streams[0].body, "requestType").String())
	require.Equal(t, "gemini-4-hydrogen-medium", gjson.Get(streams[0].body, "model").String())
	require.Contains(t, gjson.Get(streams[0].body, "request.contents").Raw, defaultGeminiTextTestPrompt)
}

// (a) The account's catalog lacks the model: nothing is generated, the test
// fails naming the model and the families the account offers, and the
// account is remembered as not serving it, as a client request would.
func TestNativeAccountTestFailsWhenCatalogLacksModel(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokB"] = nativeCatalogJSON([]string{"gemini-4-hydrogen"}, "")
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9302, "tokB")

	events, body, err := runNativeAccountTest(t, svc, account, "gemini-4-neon")
	requireNativeTestFailure(t, events, body, err,
		"Model gemini-4-neon is not available on this account: its model catalog does not offer gemini-4-neon-medium. Models in this account's catalog: gemini-4-hydrogen")
	require.Empty(t, f.find("streamGenerateContent", "tokB"))
	require.True(t, svc.modelAvailability.isUnavailable(account.ID, "gemini-4-neon-medium", time.Now()))
}

// (b) Upstream answers 404 NOT_FOUND for the generation: the test fails as
// "not available" and the account is remembered as not serving the model.
func TestNativeAccountTestFailsOnUpstreamModelNotFound(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokC"] = nativeCatalogJSON([]string{"gemini-4-neon", "gemini-4-hydrogen"}, "")
	f.status = http.StatusNotFound
	f.stream = nativeNotFoundBody
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9303, "tokC")

	events, body, err := runNativeAccountTest(t, svc, account, "gemini-4-neon-high")
	requireNativeTestFailure(t, events, body, err,
		"Model gemini-4-neon-high is not available on this account: upstream answered HTTP 404 NOT_FOUND: Requested entity was not found. Models in this account's catalog: gemini-4-neon, gemini-4-hydrogen")
	require.True(t, svc.modelAvailability.isUnavailable(account.ID, "gemini-4-neon-high", time.Now()))

	// With the catalog unknown the families are not listed.
	g := newNativeFake(t)
	g.status = http.StatusNotFound
	g.stream = nativeNotFoundBody
	unknown := g.account(t, svc, 9304, "tokD")
	events, body, err = runNativeAccountTest(t, svc, unknown, "gemini-4-neon")
	requireNativeTestFailure(t, events, body, err,
		"Model gemini-4-neon is not available on this account: upstream answered HTTP 404 NOT_FOUND: Requested entity was not found")
}

// The retired-model notice (HTTP 200 whose text says the model is no longer
// available) is not an answer.
func TestNativeAccountTestFailsOnRetiredModelNotice(t *testing.T) {
	f := newNativeFake(t)
	f.catalogs["tokE"] = nativeCatalogJSON([]string{"gemini-4-neon"}, "")
	f.stream = "data: {\"response\": {\"candidates\": [{\"content\": {\"role\": \"model\", \"parts\": [{\"text\": \"Gemini 4 Neon is no longer available. Please switch to Gemini 4 Hydrogen.\"}]}}]}}\r\n\r\n"
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9305, "tokE")

	events, body, err := runNativeAccountTest(t, svc, account, "gemini-4-neon")
	requireNativeTestFailure(t, events, body, err,
		`Model gemini-4-neon is not available on this account: upstream answered "Gemini 4 Neon is no longer available. Please switch to Gemini 4 Hydrogen.". Models in this account's catalog: gemini-4-neon`)
}

// An answer without text, an empty stream, an error event or any other
// upstream status fails the test with the reason; none reports success.
func TestNativeAccountTestFailsWithoutAnswer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		stream string
		want   string
	}{
		{
			name: "empty stream",
			want: "Upstream returned HTTP 200 with an empty stream (no events)",
		},
		{
			name:   "thought only, non-STOP finish",
			stream: "data: {\"response\": {\"candidates\": [{\"content\": {\"role\": \"model\", \"parts\": [{\"text\": \"thinking\", \"thought\": true}]}, \"finishReason\": \"MAX_TOKENS\"}]}}\r\n\r\n",
			want:   "Upstream returned no answer text (HTTP 200, finishReason MAX_TOKENS, text=0 thought=1 fn=0 inline=0 empty=0)",
		},
		{
			name:   "no candidates",
			stream: "data: {\"response\": {\"usageMetadata\": {\"promptTokenCount\": 5}}}\r\n\r\n",
			want:   "Upstream returned no answer text (HTTP 200, finishReason none, no_candidates)",
		},
		{
			name:   "error event",
			stream: "data: {\"error\": {\"code\": 503, \"message\": \"The model is overloaded.\", \"status\": \"UNAVAILABLE\"}}\r\n\r\n",
			want:   "Upstream stream returned an error: UNAVAILABLE: The model is overloaded.",
		},
		{
			name:   "upstream 500",
			status: http.StatusInternalServerError,
			stream: `{"error":{"code":500,"message":"boom","status":"INTERNAL"}}`,
			want:   "Upstream returned HTTP 500: INTERNAL: boom",
		},
		{
			name:   "upstream 429 without json",
			status: http.StatusTooManyRequests,
			want:   "Upstream returned HTTP 429: Too Many Requests",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newNativeFake(t)
			f.catalogs["tokF"] = nativeCatalogJSON(allNativeFamilies, "")
			f.status = tc.status
			f.stream = tc.stream
			svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
			account := f.account(t, svc, 9306, "tokF")

			events, body, err := runNativeAccountTest(t, svc, account, "gemini-4-neon")
			requireNativeTestFailure(t, events, body, err, tc.want)
			require.False(t, svc.modelAvailability.isUnavailable(account.ID, "gemini-4-neon-medium", time.Now()))
		})
	}
}

// The admin model picker lists what the account's loaded catalog offers, and
// the whole served roster while the catalog is unknown.
func TestNativeAccountModelsFollowsLoadedCatalog(t *testing.T) {
	ids := func(accountID int64) []string {
		var out []string
		for _, m := range NativeAccountModels(accountID) {
			out = append(out, m.ID)
		}
		return out
	}
	require.Len(t, ids(9307), 22)

	f := newNativeFake(t)
	f.catalogs["tokG"] = nativeCatalogJSON([]string{"gemini-4-hydrogen"}, `"gemini-4-neon-low":{"model":"MODEL_PLACEHOLDER_M534","maxOutputTokens":262144}`)
	svc := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := f.account(t, svc, 9307, "tokG")
	_, _, err := runNativeAccountTest(t, svc, account, "gemini-4-hydrogen")
	require.NoError(t, err)

	require.Equal(t, []string{
		"gemini-4-neon", "gemini-4-neon-low",
		"gemini-4-hydrogen", "gemini-4-hydrogen-low", "gemini-4-hydrogen-medium", "gemini-4-hydrogen-high", "gemini-4-hydrogen-xhigh",
	}, ids(9307))
}
