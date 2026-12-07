// Anthropic (/v1/messages) protocol support for PlatformAntigravityNative.
//
// Antigravity serves Claude through the SAME cloudcode-pa
// v1internal:streamGenerateContent endpoint it uses for Gemini — the model
// name is simply a Claude wire ID (claude-opus-5-5-*, claude-sonnet-5-5-*).
// The native Claude path is: Anthropic request -> (the legacy pure
// translator) Gemini inner request -> agy's agent envelope, exactly as for a
// Gemini-format request (antigravity_native_agent.go) -> Gemini SSE -> (the
// legacy pure stream processor) Anthropic SSE.
//
// Differences from the legacy antigravity Claude path:
//
//  1. The client's system prompt is not given an identity patch: like every
//     native request it moves into the first user turn and agy's own
//     <identity> block is the systemInstruction.
//  2. sub2api's Gemini-only tool aggregation (call_mcp_tool, agy_list_tools,
//     injected MCP catalog text) is NOT applied — see nativeSkipsToolInjection.
//     Only the caller's own tool declarations reach the model, which is what
//     real agy.exe does for non-Gemini models.
package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
	"github.com/koval/agymimic/fingerprint"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Forward handles Anthropic-format (/v1/messages) requests for native
// accounts. Claude models are routed through the native agent pipeline;
// any other requested model is rejected with a clear Anthropic-shaped error
// pointing at the Gemini endpoints.
func (s *AntigravityNativeGatewayService) Forward(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	body []byte,
	isStickySession bool,
	opts ...NativeForwardOption,
) (*ForwardResult, error) {
	if account == nil {
		return nil, fmt.Errorf("native claude: nil account")
	}
	if account.Platform != domain.PlatformAntigravityNative {
		return nil, fmt.Errorf("native claude: wrong platform %q", account.Platform)
	}
	forwardOpts := applyNativeForwardOptions(opts)

	startTime := time.Now()

	var claudeReq antigravity.ClaudeRequest
	if err := json.Unmarshal(body, &claudeReq); err != nil {
		return nil, writeClaudeProtocolError(c, http.StatusBadRequest, "invalid_request_error", "Invalid request body")
	}
	originalModel := strings.TrimSpace(claudeReq.Model)
	if originalModel == "" {
		return nil, writeClaudeProtocolError(c, http.StatusBadRequest, "invalid_request_error", "Missing model")
	}

	// Whitelist / mapping, with the native platform's own defaults.
	mappedModel := mapAntigravityModel(account, originalModel)
	if mappedModel == "" {
		MarkOpsClientBusinessLimited(c, OpsClientBusinessLimitedReasonLocalFeatureGate)
		return nil, writeClaudeProtocolError(c, http.StatusForbidden, "permission_error",
			fmt.Sprintf("model %s not in whitelist", originalModel))
	}

	// Only agy's current families are served; a family name takes the tier
	// the caller's effort selects. A removed or unknown model gets a local
	// 404 without contacting upstream.
	wireModel, served := agynative.ResolveModel(mappedModel, claudeEffortLevel(body, &claudeReq))
	if !served {
		slog.WarnContext(ctx, "native claude: model not served",
			slog.Int64("account_id", account.ID),
			slog.String("model", originalModel),
			slog.String("mapped_model", mappedModel))
		return nil, writeClaudeProtocolError(c, http.StatusNotFound, "not_found_error", nativeModelNotServedMessage(originalModel))
	}

	// Non-Claude models over the Anthropic protocol stay unsupported: the
	// Gemini families are reachable (and already validated) through the
	// /antigravity-native/v1beta endpoints, and silently re-shaping a Gemini
	// request here would bypass the slider/wire-model contract.
	if !nativeIsClaudeModel(wireModel) {
		msg := `{"type":"error","error":{"type":"invalid_request_error","message":"native antigravity accounts accept the Anthropic /v1/messages protocol for Claude models only — use the Gemini /v1beta endpoints for Gemini models, or route this request to a legacy antigravity account"}}`
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadRequest,
			ResponseBody:           []byte(msg),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			RetryableOnSameAccount: false,
		}
	}

	// Skip an account upstream already said cannot see this model.
	if s.modelAvailability.isUnavailable(account.ID, wireModel, time.Now()) {
		return nil, nativeModelUnavailableError(wireModel, true)
	}

	// Same proactive guards as ForwardGemini so a dead or exhausted account
	// fails over instead of burning the request.
	if s.nativeIsReauthRequired(account.ID) {
		s.pauseAccountForReauth(ctx, account, "USAGE WINDOWS snapshot flagged needs_reauth", nil)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusUnauthorized,
			ResponseBody:           []byte(`{"type":"error","error":{"type":"authentication_error","message":"Antigravity native account needs re-authentication."}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
		}
	}
	if s.nativeIsFamilyExhausted(account.ID, wireModel) {
		resetAt := s.nativeFamilyResetForModel(account.ID, wireModel)
		if !resetAt.IsZero() && s.accountRepo != nil {
			_ = s.accountRepo.SetRateLimited(ctx, account.ID, resetAt)
		}
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusTooManyRequests,
			ResponseBody:           []byte(`{"type":"error","error":{"type":"rate_limit_error","message":"Antigravity native account model family is exhausted."}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
		}
	}

	cli, proxyURL, err := s.clientFor(ctx, account)
	if err != nil {
		uErr := classifyNativeUpstreamErr(err, "getClient")
		if uErr.StatusCode == http.StatusUnauthorized {
			s.pauseAccountForReauth(ctx, account, err.Error(), uErr.ResponseBody)
		}
		return nil, uErr
	}
	acct, sku, err := s.prepareNativeGeneration(ctx, account, cli, proxyURL, wireModel, true)
	if err != nil {
		return nil, err
	}

	// Reuse the legacy pure Claude -> Gemini translator, then keep only its
	// inner request: the agent envelope replaces the legacy one.
	wrapped, err := antigravity.TransformClaudeToGeminiWithOptions(&claudeReq, acct.project, wireModel, claudeTransformOptions())
	if err != nil {
		return nil, writeClaudeProtocolError(c, http.StatusBadRequest, "invalid_request_error", "Invalid request")
	}
	innerBody, err := extractNativeInnerRequest(wrapped)
	if err != nil {
		return nil, fmt.Errorf("native claude: extract inner request: %w", err)
	}

	// Schema normalization only. Tool INJECTION stays off for Claude
	// (nativeSkipsToolInjection), so the model sees exactly the caller's own
	// declarations, matching real agy.exe.
	innerBody, toolReport, err := preprocessNativeBody(innerBody, false, "", s.resolveMcpDiscoveryMode(ctx), s.resolveToolCallMode(ctx))
	if err != nil {
		return nil, fmt.Errorf("native claude: tool preprocess: %w", err)
	}

	// Anthropic legitimately allows a trailing assistant turn (prefill), but
	// this upstream refuses any request whose final Gemini turn is a model
	// turn other than a tool result, and misreports it as a missing
	// thought_signature when that turn holds an unsigned function call.
	// Reject locally with the accurate reason instead of failing over.
	if endsWithModelTurn, shape := geminiRequestEndsWithModelTurn(innerBody); endsWithModelTurn {
		slog.WarnContext(ctx, "native claude: rejecting request ending with an assistant turn",
			slog.Int64("account_id", account.ID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.String("last_turn", shape))
		return nil, writeClaudeProtocolError(c, http.StatusBadRequest, "invalid_request_error",
			nativeTrailingModelTurnMessage)
	}

	clientKey := ""
	if claudeReq.Metadata != nil {
		clientKey = claudeReq.Metadata.UserID
	}
	convKey := acct.conversationKey(forwardOpts.conversationScope, clientKey, json.RawMessage(gjson.GetBytes(innerBody, "contents").Raw))

	slog.InfoContext(ctx, "native: claude request prepared",
		slog.Int64("account_id", account.ID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.Bool("stream", claudeReq.Stream),
		slog.Bool("tool_injection", false),
		slog.Int("builtin_tools_count", len(toolReport.BuiltinTools)),
		slog.Int("schemas_normalized", toolReport.Normalized))

	// Arm the play uploader with THIS account's token + proxy; the
	// telemetry observation starts inside send, with the ids the envelope
	// carries. Antigravity only streams; a non-streaming client request is
	// served by collecting the stream and converting once (same as legacy).
	s.armNativeTelemetryUploader(ctx, acct, cli, proxyURL)
	s.nativeTelemetryStartupBatch(acct)
	resp, envelope, tcall, err := s.agent.send(ctx, cli, acct, sku, innerBody, convKey)
	if err != nil {
		var reqErr *nativeRequestError
		if errors.As(err, &reqErr) {
			return nil, writeClaudeProtocolError(c, http.StatusBadRequest, "invalid_request_error", reqErr.Error())
		}
		uErr := classifyNativeUpstreamErr(err, "upstream")
		if uErr.StatusCode == http.StatusUnauthorized {
			s.pauseAccountForReauth(ctx, account, err.Error(), uErr.ResponseBody)
		}
		return nil, uErr
	}
	defer func() { _ = resp.Body.Close() }()

	// A rejected thinking signature is recoverable: the reasoning text is
	// still valid context, only its provenance proof is not. Rather than
	// killing the caller's turn with a 400 they cannot act on, demote every
	// thinking part to plain text and retry once on the SAME account.
	//
	// This happens whenever replayed thinking blocks carry a signature this
	// upstream will not accept: history produced by a different provider or
	// proxy, a client that reconstructs blocks (omp replays unsigned thinking
	// as `signature: ""` unless compat.replayUnsignedThinking is false), or a
	// truncated/edited transcript. Verified live: a corrupted signature
	// returns 400 `messages.1.content.0: Invalid \x60signature\x60 in \x60thinking\x60 block`,
	// while the same request with thinking demoted to text returns 200.
	if resp.StatusCode == http.StatusBadRequest {
		raw, _ := io.ReadAll(resp.Body)
		retryBody, demoted := []byte(nil), 0
		if claudeSignatureRejected(raw) {
			retryBody, demoted = demoteGeminiThoughtPartsToText(innerBody)
		}
		// Nothing to demote (or an unrelated 400): answer from the body we
		// already consumed. Re-reading resp.Body here would yield zero bytes
		// and turn a precise upstream message into a blind failover.
		if demoted == 0 {
			return s.handleClaudeUpstreamStatus(ctx, c, account, originalModel, wireModel, claudeReq.Stream, resp, raw, envelope)
		}

		logNativeUpstreamError(ctx, account.ID, originalModel, wireModel, "streamGenerateContent", claudeReq.Stream, resp.StatusCode, resp.Header, raw, envelope)
		slog.WarnContext(ctx, "native claude: upstream rejected thinking signature, retrying without signed thinking",
			slog.Int64("account_id", account.ID),
			slog.String("model", originalModel),
			slog.Int("thought_parts_demoted", demoted))

		retryResp, retryEnvelope, retryTcall, retryErr := s.agent.send(ctx, cli, acct, sku, retryBody, convKey)
		if retryErr != nil {
			uErr := classifyNativeUpstreamErr(retryErr, "upstream")
			if uErr.StatusCode == http.StatusUnauthorized {
				s.pauseAccountForReauth(ctx, account, retryErr.Error(), uErr.ResponseBody)
			}
			return nil, uErr
		}
		_ = resp.Body.Close()
		resp, envelope, tcall = retryResp, retryEnvelope, retryTcall
		defer func() { _ = retryResp.Body.Close() }()
		c.Header("X-Sub2api-Thinking", "demoted_signature_rejected")
	}

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return s.handleClaudeUpstreamStatus(ctx, c, account, originalModel, wireModel, claudeReq.Stream, resp, raw, envelope)
	}

	requestID := resp.Header.Get("x-request-id")
	if requestID != "" {
		c.Header("x-request-id", requestID)
	}

	var streamRes *antigravityStreamResult
	if claudeReq.Stream {
		streamRes, err = claudeStreamingResponseShared(s.settingService, c, s.telemetryResponse(resp, tcall), startTime, originalModel)
	} else {
		streamRes, err = claudeStreamToNonStreamingShared(s.settingService, c, s.telemetryResponse(resp, tcall), startTime, originalModel)
	}
	if err != nil {
		return nil, err
	}
	usage := streamRes.usage
	if usage == nil {
		usage = &ClaudeUsage{}
	}

	return &ForwardResult{
		RequestID:        requestID,
		Usage:            *usage,
		Model:            originalModel,
		UpstreamModel:    wireModel,
		Stream:           claudeReq.Stream,
		Duration:         time.Since(startTime),
		FirstTokenMs:     streamRes.firstTokenMs,
		ClientDisconnect: streamRes.clientDisconnect,
	}, nil
}

// claudeTransformOptions keeps the translator from patching an identity into
// the system prompt: the agent envelope sends agy's own <identity> block and
// moves the client's prompt into the first user turn.
func claudeTransformOptions() antigravity.TransformOptions {
	opts := antigravity.DefaultTransformOptions()
	opts.EnableIdentityPatch = false
	return opts
}

// legacySystemPromptEndMarker is the separator the legacy translator appends
// to every system prompt for its identity patch. Without the patch it is
// noise, and on the agent wire it would land in the user's first turn.
const legacySystemPromptEndMarker = "\n--- [SYSTEM_PROMPT_END] ---"

// extractNativeInnerRequest peels the `request` object out of the envelope
// produced by TransformClaudeToGeminiWithOptions, without the legacy system
// prompt end marker. The agent envelope is built from it; the legacy envelope
// would otherwise be taken for a client-built one and passed through.
func extractNativeInnerRequest(wrapped []byte) ([]byte, error) {
	if !gjson.ValidBytes(wrapped) {
		return nil, fmt.Errorf("transformed body is not valid JSON")
	}
	inner := gjson.GetBytes(wrapped, "request")
	if !inner.Exists() || !inner.IsObject() {
		return nil, fmt.Errorf("transformed body has no request object")
	}
	out := []byte(inner.Raw)
	parts := gjson.GetBytes(out, "systemInstruction.parts").Array()
	kept := make([]json.RawMessage, 0, len(parts))
	for _, part := range parts {
		if part.Get("text").String() != legacySystemPromptEndMarker {
			kept = append(kept, json.RawMessage(part.Raw))
		}
	}
	if len(kept) == len(parts) {
		return out, nil
	}
	var err error
	if len(kept) == 0 {
		out, err = sjson.DeleteBytes(out, "systemInstruction")
	} else {
		out, err = sjson.SetBytes(out, "systemInstruction.parts", kept)
	}
	if err != nil {
		return nil, fmt.Errorf("drop system prompt end marker: %w", err)
	}
	return out, nil
}

// claudeUpstreamFailure maps a non-200 upstream response to the same failover
// semantics ForwardGemini uses, but with an Anthropic-shaped body so Claude
// clients can parse the error.
//
// Same-account retries are reserved for version rejections, exactly as
// ForwardGemini does. Anything else — notably a 400 caused by an invalid
// client request such as a sub-floor thinking budget — is permanent for this
// payload, so retrying it burns the same-account retry budget and then every
// account in the group on a request that can never succeed. Observed in
// production on 2026-09-04: one bad budget produced 3 same-account retries
// followed by 10 account switches.
func (s *AntigravityNativeGatewayService) claudeUpstreamFailure(
	ctx context.Context,
	account *Account,
	mappedModel string,
	resp *http.Response,
	raw []byte,
) error {
	retryable := isAntigravityVersionRejection(resp.StatusCode, raw)
	if retryable {
		slog.WarnContext(ctx, "native claude: upstream rejected version, forcing fingerprint refresh",
			slog.Int64("account_id", account.ID),
			slog.Int("status", resp.StatusCode))
		fingerprint.ForceRefresh()
	}
	if resp.StatusCode == http.StatusForbidden {
		upstreamMsg := extractAgyErrorMessage(raw)
		switch classifyForbiddenType(string(raw)) {
		case forbiddenTypeValidation:
			s.pauseAccountForValidation(ctx, account, upstreamMsg, raw, extractValidationURL(string(raw)))
		case forbiddenTypeViolation:
			s.pauseAccountForViolation(ctx, account, upstreamMsg, raw)
		}
	}
	if (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized) &&
		nativeBodyIndicatesReauth(raw) {
		s.pauseAccountForReauth(ctx, account, extractAgyErrorMessage(raw), raw)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		s.nativeMarkFamilyExhaustedInCache(ctx, account, mappedModel, raw)
	}

	kind := FailoverKindUnspecified
	if nativeUpstreamModelNotFound(resp.StatusCode, raw) {
		s.modelAvailability.markUnavailable(account.ID, mappedModel, time.Now())
		kind = FailoverKindModelUnavailable
	}

	return &UpstreamFailoverError{
		StatusCode:             resp.StatusCode,
		ResponseBody:           claudeErrorBody(resp.StatusCode, raw),
		ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
		RetryableOnSameAccount: retryable,
		Kind:                   kind,
	}
}

// claudeErrorBody renders an Anthropic-shaped error envelope, preserving the
// upstream message when one can be extracted.
func claudeErrorBody(status int, raw []byte) []byte {
	msg := strings.TrimSpace(extractAntigravityErrorMessage(raw))
	msg = sanitizeUpstreamErrorMessage(msg)
	if msg == "" {
		msg = fmt.Sprintf("upstream returned HTTP %d", status)
	}
	errType := "api_error"
	switch status {
	case http.StatusUnauthorized:
		errType = "authentication_error"
	case http.StatusForbidden:
		errType = "permission_error"
	case http.StatusTooManyRequests:
		errType = "rate_limit_error"
	case http.StatusBadRequest:
		errType = "invalid_request_error"
	}
	payload, err := json.Marshal(map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errType,
			"message": msg,
		},
	})
	if err != nil {
		return []byte(`{"type":"error","error":{"type":"api_error","message":"upstream request failed"}}`)
	}
	return payload
}

// claudeEffortLevel derives the effort level used to pick a tier for a Claude
// level-tier virtual alias. Anthropic clients express effort in two ways:
//
//   - output_config.effort ("low" | "medium" | "high" | "max"), which wins;
//   - thinking.budget_tokens, bucketed against the budgets harnesses such as
//     omp send per effort (1024 / 4096 → low, 8192 → medium, 16384+ → high).
//
// No signal — thinking absent, disabled, or adaptive without a budget — yields
// "" so the alias resolves to the medium tier.
func claudeEffortLevel(body []byte, req *antigravity.ClaudeRequest) string {
	if effort := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, "output_config.effort").String())); effort != "" {
		return effort
	}
	if req == nil || req.Thinking == nil || req.Thinking.BudgetTokens <= 0 {
		return ""
	}
	if req.Thinking.Type != "enabled" && req.Thinking.Type != "adaptive" {
		return ""
	}
	switch budget := req.Thinking.BudgetTokens; {
	case budget <= 4096:
		return "low"
	case budget <= 8192:
		return "medium"
	default:
		return "high"
	}
}

// claudeRequestIsPermanentlyInvalid reports whether an upstream 400 describes a
// request that no account can satisfy, so failover is pointless. Detected from
// the provider's own Anthropic-shaped validation messages, e.g.
// "prompt is too long: 2917140 tokens > 1000000 maximum" or
// "thinking.enabled.budget_tokens: Input should be greater than or equal to 1024"
// (both observed live 2026-09-04).
func claudeRequestIsPermanentlyInvalid(raw []byte) bool {
	if isPromptTooLongError(raw) {
		return true
	}
	msg := strings.ToLower(strings.TrimSpace(extractAntigravityErrorMessage(raw)))
	if msg == "" {
		msg = strings.ToLower(string(raw))
	}
	// Re-auth signals must keep their own handling (account-specific).
	if nativeBodyIndicatesReauth(raw) {
		return false
	}
	for _, marker := range []string{
		"budget_tokens",
		"invalid_request_error",
		"input should be",
		"is too long",
		"must be greater than",
	} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// claudeUpstreamMessage extracts the provider's message for client display,
// falling back to a generic description when none can be parsed.
func claudeUpstreamMessage(raw []byte, status int) string {
	msg := sanitizeUpstreamErrorMessage(strings.TrimSpace(extractAntigravityErrorMessage(raw)))
	if msg == "" {
		return fmt.Sprintf("upstream returned HTTP %d", status)
	}
	// The Antigravity wrapper nests the Anthropic error JSON inside `message`;
	// surface the inner human-readable text when present.
	if inner := gjson.Get(msg, "error.message"); inner.Exists() && strings.TrimSpace(inner.String()) != "" {
		return inner.String()
	}
	return msg
}

// handleClaudeUpstreamStatus answers a non-200 upstream status. Split out of
// Forward so the signature-recovery path can hand back a body it already read
// without double-consuming resp.Body.
func (s *AntigravityNativeGatewayService) handleClaudeUpstreamStatus(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	originalModel string,
	mappedModel string,
	stream bool,
	resp *http.Response,
	raw []byte,
	envelope []byte,
) (*ForwardResult, error) {
	logNativeUpstreamError(ctx, account.ID, originalModel, mappedModel, "streamGenerateContent", stream, resp.StatusCode, resp.Header, raw, envelope)

	// A payload-level 400 (oversized prompt, invalid thinking budget, …)
	// can never be fixed by another account: every account would repeat
	// the same validation failure. Answer the caller directly with the
	// provider's own message instead of entering the failover loop, which
	// otherwise burns the whole group and reports a generic 502 — observed
	// 2026-09-04: one oversized prompt caused 26 account switches and the
	// precise "prompt is too long: … > 1000000 maximum" never reached the
	// client.
	if resp.StatusCode == http.StatusBadRequest && claudeRequestIsPermanentlyInvalid(raw) {
		slog.WarnContext(ctx, "native claude: terminal invalid request, skipping failover",
			slog.Int64("account_id", account.ID),
			slog.String("model", originalModel),
			slog.String("upstream_message", sanitizeUpstreamErrorMessage(strings.TrimSpace(extractAntigravityErrorMessage(raw)))))
		return nil, writeClaudeProtocolError(c, http.StatusBadRequest, "invalid_request_error",
			claudeUpstreamMessage(raw, http.StatusBadRequest))
	}
	return nil, s.claudeUpstreamFailure(ctx, account, mappedModel, resp, raw)
}

// claudeSignatureRejected recognizes the upstream rejection of a replayed
// thinking signature, e.g.
// "messages.1.content.0: Invalid `signature` in `thinking` block".
// Matched on the stable words only, so backtick/quote styling and the message
// index cannot break detection.
func claudeSignatureRejected(raw []byte) bool {
	msg := strings.ToLower(extractAntigravityErrorMessage(raw))
	if msg == "" {
		msg = strings.ToLower(string(raw))
	}
	if !strings.Contains(msg, "signature") {
		return false
	}
	if !strings.Contains(msg, "thinking") {
		return false
	}
	return strings.Contains(msg, "invalid") || strings.Contains(msg, "does not match")
}

// demoteGeminiThoughtPartsToText rewrites every thought part into an ordinary
// text part, dropping its signature, and reports how many it converted.
//
// The reasoning text stays in context (the model keeps its prior chain), only
// the unverifiable provenance marker is removed. Parts that carry no text are
// dropped outright: an empty text part is not a legal Gemini part.
func demoteGeminiThoughtPartsToText(body []byte) ([]byte, int) {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return body, 0
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var data map[string]any
	if err := decoder.Decode(&data); err != nil {
		return body, 0
	}
	demoted := demoteThoughtPartsIn(data)
	if demoted == 0 {
		return body, 0
	}
	out, err := json.Marshal(data)
	if err != nil {
		return body, 0
	}
	return out, demoted
}

func demoteThoughtPartsIn(data map[string]any) int {
	demoted := 0
	if contents, ok := data["contents"].([]any); ok {
		for _, item := range contents {
			content, ok := item.(map[string]any)
			if !ok {
				continue
			}
			parts, ok := content["parts"].([]any)
			if !ok {
				continue
			}
			kept := make([]any, 0, len(parts))
			for _, p := range parts {
				part, ok := p.(map[string]any)
				if !ok {
					kept = append(kept, p)
					continue
				}
				isThought, _ := part["thought"].(bool)
				_, hasSignature := part["thoughtSignature"]
				if !isThought && !hasSignature {
					kept = append(kept, p)
					continue
				}
				// A signed functionCall must keep its shape; only reasoning
				// parts are demoted. Stripping the signature is enough there.
				if _, isCall := part["functionCall"]; isCall {
					delete(part, "thoughtSignature")
					kept = append(kept, part)
					demoted++
					continue
				}
				text, _ := part["text"].(string)
				if strings.TrimSpace(text) == "" {
					demoted++
					continue
				}
				kept = append(kept, map[string]any{"text": text})
				demoted++
			}
			content["parts"] = kept
		}
	}
	if request, ok := data["request"].(map[string]any); ok {
		demoted += demoteThoughtPartsIn(request)
	}
	return demoted
}
