package service

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestNativeClaudeModelDetection(t *testing.T) {
	claude := []string{
		"claude-sonnet-5-5-low",
		"claude-opus-5-5-high",
		"models/claude-sonnet-5-5-medium",
		"CLAUDE-OPUS-5-5-LOW",
	}
	for _, m := range claude {
		if !nativeIsClaudeModel(m) {
			t.Errorf("nativeIsClaudeModel(%q) = false, want true", m)
		}
		if !nativeSkipsToolInjection(m) {
			t.Errorf("nativeSkipsToolInjection(%q) = false, want true", m)
		}
	}
	for _, m := range []string{"gemini-4-neon-high", "gemini-4-carbon", "models/gemini-4-hydrogen-xhigh"} {
		if nativeIsClaudeModel(m) {
			t.Errorf("nativeIsClaudeModel(%q) = true, want false", m)
		}
		if nativeSkipsToolInjection(m) {
			t.Errorf("nativeSkipsToolInjection(%q) = true, want false for Gemini", m)
		}
	}
}

// Tool INJECTION must be off for Claude: the caller's own declarations pass
// through untouched, no call_mcp_tool aggregator is declared, and no MCP
// catalog / single-name instruction text is prepended to systemInstruction.
func TestPreprocessNativeBody_ClaudeSkipsToolInjection(t *testing.T) {
	body := []byte(`{
		"contents":[{"role":"user","parts":[{"text":"hi"}]}],
		"systemInstruction":{"role":"user","parts":[{"text":"CALLER SYSTEM PROMPT"}]},
		"tools":[{"functionDeclarations":[
			{"name":"mcp__files_read","parametersJsonSchema":{"type":"object","properties":{"path":{"type":"string"}}}},
			{"name":"read"}
		]}]
	}`)

	out, report, err := preprocessNativeBody(body, false, "call_mcp_tool", "both", "single_name")
	if err != nil {
		t.Fatalf("preprocess: %v", err)
	}
	if report.AggregatorOn {
		t.Error("AggregatorOn = true, want false for Claude")
	}
	names := map[string]bool{}
	gjson.GetBytes(out, "tools.0.functionDeclarations").ForEach(func(_, v gjson.Result) bool {
		names[v.Get("name").String()] = true
		return true
	})
	if !names["mcp__files_read"] {
		t.Errorf("caller mcp tool was dropped: %s", out)
	}
	if !names["read"] {
		t.Errorf("caller builtin tool was dropped: %s", out)
	}
	if names[defaultMcpAggregatorName] {
		t.Errorf("aggregator declaration was injected: %s", out)
	}
	if names[defaultListToolsName] {
		t.Errorf("agy_list_tools declaration was injected: %s", out)
	}
	sysText := gjson.GetBytes(out, "systemInstruction.parts.0.text").String()
	if !strings.Contains(sysText, "CALLER SYSTEM PROMPT") {
		t.Errorf("caller system prompt lost: %q", sysText)
	}
	if strings.Contains(sysText, mcpCatalogStartMarker) || strings.Contains(sysText, singleNameInstructionsStartMarker) {
		t.Errorf("tool instruction text was injected: %q", sysText)
	}
	// JSON-Schema conversion still runs so upstream accepts caller tools.
	if got := gjson.GetBytes(out, "tools.0.functionDeclarations.0.parameters.type").String(); got != "OBJECT" {
		t.Errorf("schema not normalized to Gemini form: %s", out)
	}
	if gjson.GetBytes(out, "tools.0.functionDeclarations.0.parametersJsonSchema").Exists() {
		t.Errorf("parametersJsonSchema not removed: %s", out)
	}
}

func TestExtractNativeInnerRequest(t *testing.T) {
	wrapped := []byte(`{"project":"p","model":"claude-sonnet-5-5-low","requestType":"agent","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"sessionId":"7"}}`)
	inner, err := extractNativeInnerRequest(wrapped)
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if gjson.GetBytes(inner, "contents.0.parts.0.text").String() != "hi" {
		t.Fatalf("inner request lost contents: %s", inner)
	}
	if gjson.GetBytes(inner, "model").Exists() || gjson.GetBytes(inner, "requestType").Exists() {
		t.Fatalf("envelope fields leaked into inner request: %s", inner)
	}

	if _, err := extractNativeInnerRequest([]byte(`{"model":"x"}`)); err == nil {
		t.Fatal("expected error when request object is absent")
	}
	if _, err := extractNativeInnerRequest([]byte(`{`)); err == nil {
		t.Fatal("expected error on invalid JSON")
	}
}

func TestClaudeErrorBodyShape(t *testing.T) {
	cases := map[int]string{
		http.StatusUnauthorized:    "authentication_error",
		http.StatusForbidden:       "permission_error",
		http.StatusTooManyRequests: "rate_limit_error",
		http.StatusBadRequest:      "invalid_request_error",
		http.StatusBadGateway:      "api_error",
	}
	for status, wantType := range cases {
		raw := claudeErrorBody(status, nil)
		var parsed struct {
			Type  string `json:"type"`
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			t.Fatalf("status %d: invalid JSON %s", status, raw)
		}
		if parsed.Type != "error" {
			t.Errorf("status %d: type = %q, want error", status, parsed.Type)
		}
		if parsed.Error.Type != wantType {
			t.Errorf("status %d: error.type = %q, want %q", status, parsed.Error.Type, wantType)
		}
		if parsed.Error.Message == "" {
			t.Errorf("status %d: empty message", status)
		}
	}
}

// A permanent client-side 400 must not consume same-account retries: observed
// in production on 2026-09-04, a sub-floor thinking budget produced 3
// same-account retries and then 10 account switches on a request that could
// never succeed. Only version rejections may retry on the same account, which
// is exactly what ForwardGemini does.
func TestClaudeUpstreamFailureRetrySemantics(t *testing.T) {
	svc := &AntigravityNativeGatewayService{}
	account := &Account{ID: 7}
	invalidBudget := []byte(`{"error":{"code":400,"message":"{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"thinking.enabled.budget_tokens: Input should be greater than or equal to 1024\"}}","status":"INVALID_ARGUMENT"}}`)

	err := svc.claudeUpstreamFailure(context.Background(), account, "claude-sonnet-5-5-medium",
		&http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{}}, invalidBudget)

	failover, ok := err.(*UpstreamFailoverError)
	if !ok {
		t.Fatalf("expected *UpstreamFailoverError, got %T", err)
	}
	if failover.RetryableOnSameAccount {
		t.Error("invalid-request 400 must not be retried on the same account")
	}
	if failover.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", failover.StatusCode)
	}
	// The provider's precise message must reach the client in Anthropic shape.
	var parsed struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if jsonErr := json.Unmarshal(failover.ResponseBody, &parsed); jsonErr != nil {
		t.Fatalf("response body is not JSON: %s", failover.ResponseBody)
	}
	if parsed.Type != "error" || parsed.Error.Type != "invalid_request_error" {
		t.Errorf("unexpected error envelope: %s", failover.ResponseBody)
	}
	if !strings.Contains(parsed.Error.Message, "1024") {
		t.Errorf("upstream detail lost, client cannot self-correct: %s", failover.ResponseBody)
	}

	// A 5xx is also not a same-account retry (only version rejection is).
	serverErr := svc.claudeUpstreamFailure(context.Background(), account, "claude-sonnet-5-5-medium",
		&http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}}, []byte(`{"error":{"message":"boom"}}`))
	if fo, ok := serverErr.(*UpstreamFailoverError); !ok || fo.RetryableOnSameAccount {
		t.Errorf("502 must not set RetryableOnSameAccount: %#v", serverErr)
	}
}

// Payload-level 400s are permanent for every account, so they must be
// classified as terminal (no failover). Messages are the provider's own,
// observed live on 2026-09-04.
func TestClaudeRequestIsPermanentlyInvalid(t *testing.T) {
	promptTooLong := []byte(`{"error":{"code":400,"message":"{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"prompt is too long: 2917140 tokens > 1000000 maximum\"}}","status":"INVALID_ARGUMENT"}}`)
	subFloorBudget := []byte(`{"error":{"code":400,"message":"{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"thinking.enabled.budget_tokens: Input should be greater than or equal to 1024\"}}","status":"INVALID_ARGUMENT"}}`)
	maxTokensRule := []byte(`{"error":{"code":400,"message":"{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"` + "`max_tokens`" + ` must be greater than ` + "`thinking.budget_tokens`" + `\"}}","status":"INVALID_ARGUMENT"}}`)

	for name, body := range map[string][]byte{
		"prompt too long":  promptTooLong,
		"sub-floor budget": subFloorBudget,
		"max_tokens rule":  maxTokensRule,
	} {
		if !claudeRequestIsPermanentlyInvalid(body) {
			t.Errorf("%s: expected terminal classification", name)
		}
	}

	// Re-auth keeps its own account-specific handling and must NOT be terminal.
	reauth := []byte(`{"error":{"code":400,"message":"invalid_grant: Re-auth Required","status":"INVALID_ARGUMENT"}}`)
	if claudeRequestIsPermanentlyInvalid(reauth) {
		t.Error("re-auth 400 must stay non-terminal so the account can be paused/rotated")
	}
}

// The client must receive the provider's actionable text, not a generic error.
func TestClaudeUpstreamMessageUnwrapsProviderText(t *testing.T) {
	raw := []byte(`{"error":{"code":400,"message":"{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"prompt is too long: 2917140 tokens > 1000000 maximum\"}}","status":"INVALID_ARGUMENT"}}`)
	got := claudeUpstreamMessage(raw, http.StatusBadRequest)
	if !strings.Contains(got, "1000000 maximum") {
		t.Fatalf("provider detail lost: %q", got)
	}

	if got := claudeUpstreamMessage(nil, http.StatusBadGateway); !strings.Contains(got, "502") {
		t.Fatalf("fallback message missing status: %q", got)
	}
}
