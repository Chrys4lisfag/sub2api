package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// ---------------------------------------------------------------------------
// unwrapAgyResponseEnvelope*
// ---------------------------------------------------------------------------

// TestUnwrapBody_StripsResponseWrapper covers the agymimic non-streaming
// shape: {"response":{...},"traceId":"…","metadata":{}}. Standard Gemini SDKs
// expect the inner object at the top level.
func TestUnwrapBody_StripsResponseWrapper(t *testing.T) {
	in := []byte(`{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]}}],"usageMetadata":{"promptTokenCount":3}},"traceId":"abc","metadata":{}}`)
	out := unwrapAgyResponseEnvelopeBody(in)
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("unwrapped body is not valid JSON: %v\nraw: %s", err, out)
	}
	if _, ok := got["candidates"]; !ok {
		t.Fatalf("candidates missing at top level: %s", out)
	}
	if _, ok := got["usageMetadata"]; !ok {
		t.Fatalf("usageMetadata missing at top level: %s", out)
	}
	if _, ok := got["response"]; ok {
		t.Fatalf("response key should be gone: %s", out)
	}
}

// TestUnwrapBody_PassthroughForAlreadyCanonical confirms a payload that
// already has candidates at the top is returned untouched (so the unwrapper
// is safe to chain through any forwarder, including the legacy antigravity
// gateway if we ever fold paths together).
func TestUnwrapBody_PassthroughForAlreadyCanonical(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]}}]}`)
	out := unwrapAgyResponseEnvelopeBody(in)
	if string(out) != string(in) {
		t.Fatalf("canonical body mutated: got %s", out)
	}
}

func TestUnwrapBody_PassthroughForInvalidJSON(t *testing.T) {
	in := []byte(`not-json`)
	out := unwrapAgyResponseEnvelopeBody(in)
	if string(out) != string(in) {
		t.Fatalf("invalid JSON mutated: got %s", out)
	}
}

// TestUnwrapLine_StreamingChunk covers the streaming case — each `data:` line
// carries the same envelope and needs the same unwrap, but the `data:` prefix
// and trailing newline must survive.
func TestUnwrapLine_StreamingChunk(t *testing.T) {
	in := []byte(`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"Hi"}]}}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":1,"totalTokenCount":4}},"traceId":"x","metadata":{}}` + "\n")
	out := unwrapAgyResponseEnvelopeLine(in)
	s := string(out)
	if !strings.HasPrefix(s, "data: {") {
		t.Fatalf("data prefix lost: %q", s)
	}
	if !strings.HasSuffix(s, "\n") {
		t.Fatalf("trailing newline lost: %q", s)
	}
	if strings.Contains(s, `"response":`) {
		t.Fatalf("response wrapper still present: %q", s)
	}
	if !strings.Contains(s, `"candidates":`) || !strings.Contains(s, `"usageMetadata":`) {
		t.Fatalf("candidates/usage not surfaced: %q", s)
	}
}

// TestUnwrapLine_PreservesCRLF — Windows / proxied clients sometimes emit
// CRLF SSE framing; the unwrapper must keep CR + LF as-is so downstream
// parsers don't choke.
func TestUnwrapLine_PreservesCRLF(t *testing.T) {
	in := []byte(`data: {"response":{"candidates":[]}}` + "\r\n")
	out := unwrapAgyResponseEnvelopeLine(in)
	if !strings.HasSuffix(string(out), "\r\n") {
		t.Fatalf("CRLF lost: %q", string(out))
	}
}

// TestUnwrapLine_PassthroughForNonDataLines — keep-alive comments and blank
// keep-alive lines must not be rewritten.
func TestUnwrapLine_PassthroughForNonDataLines(t *testing.T) {
	for _, in := range [][]byte{
		[]byte("\n"),
		[]byte(": keep-alive\n"),
		[]byte("event: ping\n"),
	} {
		out := unwrapAgyResponseEnvelopeLine(in)
		if string(out) != string(in) {
			t.Fatalf("non-data line mutated: in=%q out=%q", in, out)
		}
	}
}

// ---------------------------------------------------------------------------
// inspectGeminiResponseForAnomalies
// ---------------------------------------------------------------------------

func TestInspectAnomalies_CleanText(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]},"finishReason":"STOP"}]}`)
	a, _ := inspectGeminiResponseForAnomalies(in)
	if a != "" {
		t.Fatalf("clean text response flagged: %s", a)
	}
}

func TestInspectAnomalies_CleanFunctionCall(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"find","args":{"paths":["."]}}}]},"finishReason":"STOP"}]}`)
	a, _ := inspectGeminiResponseForAnomalies(in)
	if a != "" {
		t.Fatalf("clean function call flagged: %s", a)
	}
}

func TestInspectAnomalies_EmptyFunctionArgs(t *testing.T) {
	// This is the omp/Zod failure case — model returned find() with no args
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"find","args":{}}}]}}]}`)
	a, d := inspectGeminiResponseForAnomalies(in)
	if a != "empty_function_args" {
		t.Fatalf("expected empty_function_args, got %q", a)
	}
	if d["function"] != "find" {
		t.Fatalf("expected function=find in details, got %v", d)
	}
}

func TestInspectAnomalies_StopWithoutContent(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":""}]},"finishReason":"STOP"}]}`)
	a, _ := inspectGeminiResponseForAnomalies(in)
	if a != "stop_without_content" {
		t.Fatalf("expected stop_without_content, got %q", a)
	}
}

func TestInspectAnomalies_ThoughtOnlyStop(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"private reasoning","thought":true}]},"finishReason":"STOP"}]}`)
	a, _ := inspectGeminiResponseForAnomalies(in)
	if a != "stop_without_content" {
		t.Fatalf("expected thought-only STOP to be unusable content, got %q", a)
	}
}

func TestInspectAnomalies_NoCandidates(t *testing.T) {
	in := []byte(`{"candidates":[]}`)
	a, _ := inspectGeminiResponseForAnomalies(in)
	if a != "no_candidates" {
		t.Fatalf("expected no_candidates, got %q", a)
	}
}

func TestInspectAnomalies_UsesUsableLaterCandidate(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"},{"content":{"parts":[{"text":"usable"}]},"finishReason":"STOP"}]}`)
	anomaly, _ := inspectGeminiResponseForAnomalies(in)
	if anomaly != "" {
		t.Fatalf("usable later candidate flagged: %q", anomaly)
	}
}

func TestInspectAnomalies_UsesValidLaterFunctionCall(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"parts":[]},"finishReason":"STOP"},{"content":{"parts":[{"functionCall":{"name":"tool","args":{"x":1}}}]},"finishReason":"STOP"}]}`)
	anomaly, _ := inspectGeminiResponseForAnomalies(in)
	if anomaly != "" {
		t.Fatalf("valid later function call flagged: %q", anomaly)
	}
}

func TestInspectAnomalies_SafetyWithoutPartsPassesThrough(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"parts":[]},"finishReason":"SAFETY"}]}`)
	anomaly, _ := inspectGeminiResponseForAnomalies(in)
	if anomaly != "" {
		t.Fatalf("SAFETY terminal flagged: %q", anomaly)
	}
}

func TestNativeSemanticEmptyCompletion(t *testing.T) {
	tests := []struct {
		name         string
		sawText      bool
		sawFunction  bool
		finishReason string
		want         bool
	}{
		{name: "empty STOP", finishReason: "STOP", want: true},
		{name: "empty lowercase stop", finishReason: "stop", want: true},
		{name: "truncated no reason", want: true},
		{name: "safety refusal", finishReason: "SAFETY", want: false},
		{name: "recitation refusal", finishReason: "RECITATION", want: false},
		{name: "answer text", sawText: true, finishReason: "STOP", want: false},
		{name: "function call", sawFunction: true, finishReason: "STOP", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isNativeSemanticEmptyCompletion(tt.sawText, tt.sawFunction, tt.finishReason); got != tt.want {
				t.Fatalf("isNativeSemanticEmptyCompletion() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNativeSemanticEmptyAnomaly(t *testing.T) {
	for _, anomaly := range []string{"stop_without_content", "no_candidates"} {
		if !isNativeSemanticEmptyAnomaly(anomaly) {
			t.Fatalf("%q should trigger semantic-empty failover", anomaly)
		}
	}
	if isNativeSemanticEmptyAnomaly("empty_function_args") {
		t.Fatal("empty function args should be logged but not classified as semantic-empty")
	}
}

func TestInspectAnomalies_PassthroughForInvalidJSON(t *testing.T) {
	a, _ := inspectGeminiResponseForAnomalies([]byte("garbage"))
	if a != "" {
		t.Fatalf("invalid JSON should not flag, got %q", a)
	}
}

// ---------------------------------------------------------------------------
// extractDataPayload
// ---------------------------------------------------------------------------

func TestExtractDataPayload(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"plain data", `data: {"candidates":[]}` + "\n", `{"candidates":[]}`},
		{"data done", "data: [DONE]\n", ""},
		{"non data event", "event: ping\n", ""},
		{"empty line", "\n", ""},
		{"data with crlf", "data: {\"x\":1}\r\n", `{"x":1}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := extractDataPayload([]byte(tc.in))
			if string(got) != tc.want {
				t.Fatalf("extractDataPayload(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// inspectStreamChunk
// ---------------------------------------------------------------------------

// Streaming chunks come in three flavors during a normal completion:
//
//	chunk 1: text fragment
//	chunk 2: text fragment
//	chunk N: thoughtSignature + text="" + finishReason=STOP  ← benign tail
//
// The original anomaly inspector only looked at the LAST chunk and
// raised stop_without_content even though chunks 1..N-1 carried text.
// inspectStreamChunk is per-chunk and the streamGeminiToClient loop
// accumulates the booleans across the entire stream.
func TestInspectStreamChunk_TextChunk(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]}}]}`)
	saw, fn, empty := inspectStreamChunk(in)
	if !saw || fn || empty != "" {
		t.Fatalf("text chunk: sawText=%v sawFn=%v emptyArgs=%q want sawText=true rest empty", saw, fn, empty)
	}
}

func TestInspectStreamChunk_FinalThoughtSignatureOnly(t *testing.T) {
	// This is the chunk that previously triggered the false-positive.
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"thoughtSignature":"abc","text":""}]},"finishReason":"STOP"}]}`)
	saw, fn, empty := inspectStreamChunk(in)
	if saw || fn || empty != "" {
		t.Fatalf("final-tail chunk should report nothing: sawText=%v sawFn=%v emptyArgs=%q", saw, fn, empty)
	}
}

func TestInspectStreamChunk_ThoughtTextIsNotAnswer(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"private reasoning","thought":true}]}}]}`)
	saw, fn, empty := inspectStreamChunk(in)
	if saw || fn || empty != "" {
		t.Fatalf("thought text must not count as answer content: sawText=%v sawFn=%v emptyArgs=%q", saw, fn, empty)
	}
}

func TestInspectStreamChunk_FunctionCallWithArgs(t *testing.T) {
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"find","args":{"paths":["."]}}}]}}]}`)
	saw, fn, empty := inspectStreamChunk(in)
	if saw || !fn || empty != "" {
		t.Fatalf("good function call: sawText=%v sawFn=%v emptyArgs=%q want sawFn=true rest false", saw, fn, empty)
	}
}

func TestInspectStreamChunks_FunctionCallThenEmptyStopIsUsable(t *testing.T) {
	chunks := [][]byte{
		[]byte(`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"call_mcp_tool","args":{"server_name":"fixture","tool_name":"get_time","arguments":{"timezone":"UTC"}}}}]}}]}`),
		[]byte(`{"candidates":[{"content":{"role":"model","parts":[]},"finishReason":"STOP"}]}`),
	}

	var sawText, sawFunctionCall bool
	finishReason := ""
	for _, chunk := range chunks {
		chunkSawText, chunkSawFunctionCall, _ := inspectStreamChunk(chunk)
		sawText = sawText || chunkSawText
		sawFunctionCall = sawFunctionCall || chunkSawFunctionCall
		if reason := payloadFinishReason(chunk); reason != "" {
			finishReason = reason
		}
	}

	if !sawFunctionCall {
		t.Fatal("earlier function call was not retained across stream")
	}
	if isNativeSemanticEmptyCompletion(sawText, sawFunctionCall, finishReason) {
		t.Fatal("functionCall followed by empty STOP must not trigger semantic-empty failover")
	}
}

func TestInspectStreamChunk_FunctionCallEmptyArgs(t *testing.T) {
	// The actual omp/Zod failure pattern.
	in := []byte(`{"candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"find","args":{}}}]}}]}`)
	saw, fn, empty := inspectStreamChunk(in)
	if saw || !fn || empty != "find" {
		t.Fatalf("empty-args fn call: sawText=%v sawFn=%v emptyArgs=%q want sawFn=true emptyArgs=find", saw, fn, empty)
	}
}

func TestInspectStreamChunk_InvalidJSON(t *testing.T) {
	saw, fn, empty := inspectStreamChunk([]byte("garbage"))
	if saw || fn || empty != "" {
		t.Fatalf("invalid JSON should be silent: %v %v %q", saw, fn, empty)
	}
}

// TestExtractAgyErrorMessage covers the upstream-body -> human-readable
// summary path used by the 403 surface (the message we put into
// account.error_message and into the test-dialog content event).
func TestExtractAgyErrorMessage(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "PERMISSION_DENIED verify",
			body: `{"error":{"code":403,"message":"Verify your account to continue.","status":"PERMISSION_DENIED"}}`,
			want: "PERMISSION_DENIED: Verify your account to continue.",
		},
		{
			name: "message only",
			body: `{"error":{"message":"nope"}}`,
			want: "nope",
		},
		{
			name: "status only",
			body: `{"error":{"status":"UNAUTHENTICATED"}}`,
			want: "UNAUTHENTICATED",
		},
		{
			name: "empty body",
			body: ``,
			want: "",
		},
		{
			name: "garbage body",
			body: `not json`,
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractAgyErrorMessage([]byte(tc.body))
			if got != tc.want {
				t.Errorf("got %q want %q", got, tc.want)
			}
		})
	}
}

// TestVerifyFlow_ParsesUpstream403 exercises the parsing helpers the
// VALIDATION_REQUIRED flow chains together (classifyForbiddenType ->
// extractValidationURL -> extractAgyErrorMessage) against a Google-
// shaped 403 body that includes both the structured
// details[].metadata.validation_url field AND the URL inside the human
// message. The point is to lock the parse outputs that the new
// pauseAccountForValidation + TestConnection surface depend on.
func TestVerifyFlow_ParsesUpstream403(t *testing.T) {
	body := `{
		"error": {
			"code": 403,
			"status": "PERMISSION_DENIED",
			"message": "Your current account is not eligible for Antigravity. Verify your account to continue. https://accounts.google.com/signin/continue?sarp=1&continue=https://developers.google.com/gemini-code-assist/auth/auth_success_gemini&plt=AKgnsbsTOKEN&flowName=GlifWebSignIn&authuser",
			"details": [{
				"@type": "type.googleapis.com/google.rpc.ErrorInfo",
				"reason": "VALIDATION_REQUIRED",
				"metadata": {
					"validation_url": "https://accounts.google.com/signin/continue?sarp=1&continue=https://developers.google.com/gemini-code-assist/auth/auth_success_gemini&plt=AKgnsbsTOKEN&flowName=GlifWebSignIn&authuser"
				}
			}]
		}
	}`
	if got := classifyForbiddenType(body); got != forbiddenTypeValidation {
		t.Errorf("classifyForbiddenType: got %q want validation", got)
	}
	url := extractValidationURL(body)
	if !strings.Contains(url, "accounts.google.com/signin/continue") {
		t.Errorf("extractValidationURL: missing google signin URL, got %q", url)
	}
	if !strings.Contains(url, "plt=AKgnsbsTOKEN") {
		t.Errorf("extractValidationURL: missing plt token (the per-account piece omp/the dialog needs), got %q", url)
	}
	msg := extractAgyErrorMessage([]byte(body))
	if !strings.Contains(msg, "PERMISSION_DENIED") || !strings.Contains(msg, "Verify your account") {
		t.Errorf("extractAgyErrorMessage: missing status/message, got %q", msg)
	}
}

// TestIsUpstreamRateLimitPayload covers the new pre-write guard that
// catches the "HTTP 200 OK with 429 inside an SSE event" case so the
// failover loop can rotate accounts before c.Writer.Write commits gin
// headers. The string shapes mirror live cloudcode-pa bodies pulled
// from production logs (compact + indented JSON variants).
func TestIsUpstreamRateLimitPayload(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{
			name: "google compact 429",
			body: `data: {"error":{"code":429,"message":"Individual quota reached.","status":"RESOURCE_EXHAUSTED"}}`,
			want: true,
		},
		{
			name: "google indented 429",
			body: `data: {
  "error": {
    "code": 429,
    "message": "Individual quota reached.",
    "status": "RESOURCE_EXHAUSTED"
  }
}`,
			want: true,
		},
		{
			name: "google QUOTA_EXHAUSTED metadata reason",
			body: `{"error":{"details":[{"reason":"QUOTA_EXHAUSTED"}]}}`,
			want: true,
		},
		{
			name: "normal candidates chunk",
			body: `data: {"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}`,
			want: false,
		},
		{
			name: "different error (validation)",
			body: `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Verify your account"}}`,
			want: false,
		},
		{
			name: "empty body",
			body: ``,
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := isUpstreamRateLimitPayload([]byte(tc.body))
			if got != tc.want {
				t.Errorf("got %v want %v\nbody=%q", got, tc.want, tc.body)
			}
		})
	}
}

func TestStreamGeminiToClient_ThoughtOnlyStopFailsOverBeforeWrite(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body: io.NopCloser(strings.NewReader(
			"data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"private reasoning\",\"thought\":true}]},\"finishReason\":\"STOP\"}]}}\n\n",
		)),
	}

	svc := &AntigravityNativeGatewayService{}
	result, err := svc.streamGeminiToClient(
		context.Background(), c, 39, resp, time.Now(),
		"gemini-3.6-flash", "gemini-3.6-flash-high", toolPrepReport{},
	)
	if result != nil {
		t.Fatalf("thought-only STOP result = %#v, want nil", result)
	}
	var failoverErr *UpstreamFailoverError
	if !errors.As(err, &failoverErr) {
		t.Fatalf("thought-only STOP error = %v, want UpstreamFailoverError", err)
	}
	if failoverErr.RetryableOnSameAccount {
		t.Fatal("thought-only STOP should switch account, not retry same account")
	}
	if diagnostic := string(failoverErr.DiagnosticResponseBody); !strings.Contains(diagnostic, "private reasoning") || !strings.Contains(diagnostic, `"finishReason":"STOP"`) {
		t.Fatalf("thought-only STOP diagnostic response missing upstream payload: %q", diagnostic)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("thought-only STOP committed %d client bytes before failover: %q", rec.Body.Len(), rec.Body.String())
	}
}

func TestStreamGeminiToClient_ThoughtThenAnswerFlushesOnce(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	upstream := strings.Join([]string{
		`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"private reasoning","thought":true}]}}]}}`,
		"",
		`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"visible answer"}]},"finishReason":"STOP"}]}}`,
		"",
	}, "\n")
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(upstream)),
	}

	svc := &AntigravityNativeGatewayService{}
	result, err := svc.streamGeminiToClient(
		context.Background(), c, 39, resp, time.Now(),
		"gemini-3.6-flash", "gemini-3.6-flash-high", toolPrepReport{},
	)
	if err != nil {
		t.Fatalf("thought+answer stream returned error: %v", err)
	}
	if result == nil {
		t.Fatal("thought+answer stream returned nil result")
	}
	out := rec.Body.String()
	if strings.Count(out, "private reasoning") != 1 || strings.Count(out, "visible answer") != 1 {
		t.Fatalf("buffered stream was not flushed exactly once: %q", out)
	}
	if strings.Index(out, "private reasoning") > strings.Index(out, "visible answer") {
		t.Fatalf("buffered thought reordered after answer: %q", out)
	}
}

func TestPassNonStreamingGemini_EmbeddedRateLimitFailsOverBeforeWrite(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	raw := []byte(`{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota"}}`)
	result, err := (&AntigravityNativeGatewayService{}).passNonStreamingGemini(
		context.Background(), c, 39, raw, time.Now(),
		"gemini-4-neon", "gemini-4-neon-high", "generateContent", []byte(`{"request":{"contents":[]}}`), toolPrepReport{},
	)
	if result != nil {
		t.Fatalf("result = %#v, want nil", result)
	}
	var failoverErr *UpstreamFailoverError
	if !errors.As(err, &failoverErr) {
		t.Fatalf("error = %v, want UpstreamFailoverError", err)
	}
	if failoverErr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", failoverErr.StatusCode)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("response committed before failover: %q", rec.Body.String())
	}
}

func TestPassNonStreamingGemini_ThoughtOnlyStopFailsOverBeforeWrite(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	raw := []byte(`{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"private reasoning","thought":true}]},"finishReason":"STOP"}]}}`)

	svc := &AntigravityNativeGatewayService{}
	result, err := svc.passNonStreamingGemini(
		context.Background(), c, 39, raw, time.Now(),
		"gemini-4-neon", "gemini-4-neon-high", "generateContent", []byte(`{"request":{"contents":[]}}`), toolPrepReport{},
	)
	if result != nil {
		t.Fatalf("thought-only STOP result = %#v, want nil", result)
	}
	var failoverErr *UpstreamFailoverError
	if !errors.As(err, &failoverErr) {
		t.Fatalf("thought-only STOP error = %v, want UpstreamFailoverError", err)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("non-streaming thought-only STOP committed %d client bytes: %q", rec.Body.Len(), rec.Body.String())
	}
}

func TestStreamGeminiToClient_SafetyFinishPassesThrough(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(
			"data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[]},\"finishReason\":\"SAFETY\"}]}}\n\n",
		)),
	}

	svc := &AntigravityNativeGatewayService{}
	result, err := svc.streamGeminiToClient(
		context.Background(), c, 39, resp, time.Now(),
		"gemini-3.6-flash", "gemini-3.6-flash-high", toolPrepReport{},
	)
	if err != nil || result == nil {
		t.Fatalf("SAFETY finish result=%#v err=%v, want passthrough success", result, err)
	}
	if !strings.Contains(rec.Body.String(), `"finishReason":"SAFETY"`) {
		t.Fatalf("SAFETY finish was not passed through: %q", rec.Body.String())
	}
}

func TestStreamGeminiToClient_UnterminatedFinalAnswerIsFlushed(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(
			`data: {"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"final answer"}]},"finishReason":"STOP"}]}}`,
		)),
	}

	svc := &AntigravityNativeGatewayService{}
	result, err := svc.streamGeminiToClient(
		context.Background(), c, 39, resp, time.Now(),
		"gemini-3.6-flash", "gemini-3.6-flash-high", toolPrepReport{},
	)
	if err != nil || result == nil {
		t.Fatalf("unterminated answer result=%#v err=%v", result, err)
	}
	if strings.Count(rec.Body.String(), "final answer") != 1 {
		t.Fatalf("unterminated final chunk not flushed exactly once: %q", rec.Body.String())
	}
}

func TestStreamGeminiToClient_MissingFinishSynthesizesOther(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(
			"data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"answer\"}]}}]}}\n\n",
		)),
	}

	svc := &AntigravityNativeGatewayService{}
	result, err := svc.streamGeminiToClient(
		context.Background(), c, 39, resp, time.Now(),
		"gemini-3.6-flash", "gemini-3.6-flash-high", toolPrepReport{},
	)
	if err != nil || result == nil {
		t.Fatalf("missing-finish stream result=%#v err=%v", result, err)
	}
	if !strings.Contains(rec.Body.String(), `"finishReason":"OTHER"`) {
		t.Fatalf("missing-finish stream lacks synthetic OTHER terminator: %q", rec.Body.String())
	}
}

func TestNativeMarkFamilyExhaustedInCache_ConcurrentCopyOnWrite(t *testing.T) {
	cache := &UsageCache{}
	initialQuota := map[string]*AntigravityModelQuota{
		"existing-model": {Utilization: 50},
	}
	initialInfo := &UsageInfo{AntigravityQuota: initialQuota}
	cache.antigravityCache.Store(int64(77), &antigravityUsageCache{
		usageInfo: initialInfo,
		timestamp: time.Now(),
	})
	service := &AntigravityNativeGatewayService{usageCache: cache}
	account := &Account{ID: 77}

	const workers = 32
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		model := fmt.Sprintf("gemini-test-%d", i)
		go func() {
			defer wg.Done()
			service.nativeMarkFamilyExhaustedInCache(context.Background(), account, model, nil)
		}()
	}
	wg.Wait()

	raw, ok := cache.antigravityCache.Load(account.ID)
	if !ok {
		t.Fatal("updated cache entry missing")
	}
	updated := raw.(*antigravityUsageCache)
	if got, want := len(updated.usageInfo.AntigravityQuota), workers+1; got != want {
		t.Fatalf("quota model count = %d, want %d", got, want)
	}
	for i := 0; i < workers; i++ {
		model := fmt.Sprintf("gemini-test-%d", i)
		if quota := updated.usageInfo.AntigravityQuota[model]; quota == nil || quota.Utilization != 100 {
			t.Fatalf("missing exhausted quota for %s: %+v", model, quota)
		}
	}
	if got := len(initialInfo.AntigravityQuota); got != 1 {
		t.Fatalf("published old quota map mutated in place: len=%d", got)
	}
}

func TestNativeGetClient_RebuildsWhenCredentialsRotate(t *testing.T) {
	service := NewAntigravityNativeGatewayService(nil, nil, nil, nil, nil, nil)
	account := &Account{
		ID:          88,
		Credentials: map[string]any{"access_token": "first-token", "refresh_token": "refresh"},
	}

	first, err := service.getClient(context.Background(), account)
	if err != nil {
		t.Fatalf("first getClient() error = %v", err)
	}
	reused, err := service.getClient(context.Background(), account)
	if err != nil {
		t.Fatalf("cached getClient() error = %v", err)
	}
	if reused != first {
		t.Fatal("unchanged credentials should reuse cached client")
	}

	account.Credentials = map[string]any{"access_token": "second-token", "refresh_token": "refresh"}
	rotated, err := service.getClient(context.Background(), account)
	if err != nil {
		t.Fatalf("rotated getClient() error = %v", err)
	}
	if rotated == first {
		t.Fatal("credential rotation reused stale native client")
	}
}

func TestNativeCredentialFingerprint_IsStableAcrossMapOrder(t *testing.T) {
	left, err := nativeCredentialFingerprint(map[string]any{"access_token": "token", "nested": map[string]any{"b": 2, "a": 1}})
	if err != nil {
		t.Fatal(err)
	}
	right, err := nativeCredentialFingerprint(map[string]any{"nested": map[string]any{"a": 1, "b": 2}, "access_token": "token"})
	if err != nil {
		t.Fatal(err)
	}
	if left != right {
		t.Fatal("equivalent credential maps produced different fingerprints")
	}
}

func TestFlushBufferedNativeResponse_EmptyBodyFailsOver(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	service := &AntigravityNativeGatewayService{}

	result, err := service.flushBufferedNativeResponse(
		context.Background(), ctx, &Account{ID: 99}, nil, []byte("  \n"),
		time.Now(), "gemini-3.6-flash", "gemini-3.6-flash", toolPrepReport{}, false, 1,
	)
	if result != nil {
		t.Fatalf("result = %+v, want nil", result)
	}
	var failoverErr *UpstreamFailoverError
	if !errors.As(err, &failoverErr) {
		t.Fatalf("error = %T %v, want UpstreamFailoverError", err, err)
	}
	if failoverErr.Kind != FailoverKindSemanticEmpty {
		t.Fatalf("failover kind = %v, want semantic empty", failoverErr.Kind)
	}
	if recorder.Body.Len() != 0 {
		t.Fatalf("empty upstream response was committed to client: %q", recorder.Body.String())
	}
}

type nativeConditionalPauseRepo struct {
	AccountRepository
	updated           bool
	observedUpdatedAt time.Time
	message           string
}

func (r *nativeConditionalPauseRepo) SetErrorIfUnchanged(_ context.Context, _ int64, observedUpdatedAt time.Time, message string) (bool, error) {
	r.observedUpdatedAt = observedUpdatedAt
	r.message = message
	return r.updated, nil
}

func TestNativeSetAccountErrorIfCurrent_RejectsStalePause(t *testing.T) {
	observed := time.Unix(1234, 0).UTC()
	repo := &nativeConditionalPauseRepo{updated: false}
	service := &AntigravityNativeGatewayService{accountRepo: repo}

	updated, err := service.setAccountErrorIfCurrent(context.Background(), &Account{ID: 7, UpdatedAt: observed}, "reauth")
	if err != nil {
		t.Fatal(err)
	}
	if updated {
		t.Fatal("stale account snapshot should not be paused")
	}
	if !repo.observedUpdatedAt.Equal(observed) || repo.message != "reauth" {
		t.Fatalf("conditional snapshot not forwarded: observed=%v message=%q", repo.observedUpdatedAt, repo.message)
	}
}

func TestNativeSetAccountErrorIfCurrent_AcceptsCurrentPause(t *testing.T) {
	repo := &nativeConditionalPauseRepo{updated: true}
	service := &AntigravityNativeGatewayService{accountRepo: repo}
	updated, err := service.setAccountErrorIfCurrent(context.Background(), &Account{ID: 7, UpdatedAt: time.Now()}, "violation")
	if err != nil {
		t.Fatal(err)
	}
	if !updated {
		t.Fatal("current account snapshot should be paused")
	}
}
