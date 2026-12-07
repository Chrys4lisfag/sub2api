// AntigravityNativeGatewayService routes inference traffic for
// PlatformAntigravityNative accounts the way real agy.exe 1.5.25 does (see
// antigravity_native_agent.go): agy's start-up calls once per account, the
// `requestType: agent` envelope, writeTrajectoryAcls per trajectory and
// v1internal:streamGenerateContent only, through github.com/koval/agymimic
// with each account's own proxy and agy's transport.
//
// Gemini-format requests are served by ForwardGemini, Anthropic-format
// requests for Claude models by Forward (antigravity_native_claude.go).
// Upstream errors are surfaced verbatim so the account scheduler can decide.
package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
	"github.com/Wei-Shaw/sub2api/internal/pkg/diagnosticcapture"
	"github.com/koval/agymimic/agent"
	"github.com/koval/agymimic/api"
	"github.com/koval/agymimic/fingerprint"
	"github.com/koval/agymimic/types"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// AntigravityNativeGatewayService is the platform=antigravity_native gateway.
type AntigravityNativeGatewayService struct {
	accountRepo    AccountRepository
	proxyRepo      ProxyRepository
	oauthService   *AntigravityNativeOAuthService
	settingService *SettingService
	chatHistoryLog *ChatHistoryLogService

	// usageCache is the shared antigravity USAGE WINDOWS cache
	// (populated by AccountUsageService.getAntigravityUsage every
	// dashboard render). Native gateway consults it BEFORE hitting
	// the upstream to proactively skip accounts whose requested-model
	// family is already at 100 % utilization. On real 429s, native
	// updates the same cache so the dashboard + subsequent selections
	// see the exhaustion — one source of truth, no parallel field.
	usageCache *UsageCache

	// Per-account agymimic Client cache — keyed by account ID. Recreated on
	// proxy/credential change (handled by callers via Invalidate).
	clientCacheMu sync.RWMutex
	clientCache   map[int64]*nativeCacheEntry

	usageCacheMu sync.Mutex

	// modelAvailability remembers per-account upstream 404s for a wire
	// model so non-entitled accounts are skipped without a round trip.
	modelAvailability nativeModelAvailability

	// agent holds the agy agent-wire state: bootstraps, catalogs and
	// conversations.
	agent *nativeAgent
}

type nativeCacheEntry struct {
	client                *api.Client
	proxyURL              string // empty = no proxy
	credentialFingerprint [sha256.Size]byte
	updatedAt             time.Time
}

func NewAntigravityNativeGatewayService(
	accountRepo AccountRepository,
	proxyRepo ProxyRepository,
	oauthService *AntigravityNativeOAuthService,
	settingService *SettingService,
	chatHistoryLog *ChatHistoryLogService,
	usageCache *UsageCache,
) *AntigravityNativeGatewayService {
	s := &AntigravityNativeGatewayService{
		accountRepo:    accountRepo,
		proxyRepo:      proxyRepo,
		oauthService:   oauthService,
		settingService: settingService,
		chatHistoryLog: chatHistoryLog,
		usageCache:     usageCache,
		clientCache:    map[int64]*nativeCacheEntry{},
		agent:          newNativeAgent(),
	}
	// Telemetry observation of every generation the agent sends. The hook
	// returns per-request state send owns; nothing is shared. Off (or a
	// failure inside) yields nil and the generation runs untouched.
	s.agent.beginTelemetry = s.beginNativeTelemetryTurn
	return s
}

// Invalidate drops the cached client and the agent state (bootstrap, catalog,
// conversations) of the given account. Call after credentials/proxy change so
// the next request rebuilds them with the fresh values.
func (s *AntigravityNativeGatewayService) Invalidate(accountID int64) {
	s.clientCacheMu.Lock()
	delete(s.clientCache, accountID)
	s.clientCacheMu.Unlock()
	s.agent.reset(accountID)
}

// resolveMcpDiscoveryMode returns the GLOBAL MCP discovery mode for
// this request. Per the project decision, discovery mode is global-only
// (no per-account override). Resolution: cached setting → default "both".
func (s *AntigravityNativeGatewayService) resolveMcpDiscoveryMode(ctx context.Context) string {
	if s.settingService == nil {
		return McpDiscoveryModeBoth
	}
	return s.settingService.GetAntigravityNativeMcpDiscoveryMode(ctx)
}

// resolveToolCallMode returns the GLOBAL tool-call mode for this
// request ("single_name" default / "agy_mimic"). Global-only setting.
// Resolution: cached setting → default "single_name".
func (s *AntigravityNativeGatewayService) resolveToolCallMode(ctx context.Context) string {
	if s.settingService == nil {
		return ToolCallModeSingleName
	}
	return s.settingService.GetAntigravityNativeToolCallMode(ctx)
}

// modeDeclaresListTool reports whether the given discovery mode causes
// agy_list_tools to be declared upstream + loop-detected.
func modeDeclaresListTool(mode string) bool {
	return mode == McpDiscoveryModeListTool || mode == McpDiscoveryModeBoth
}

// modeInjectsCatalog reports whether the given discovery mode causes a
// full MCP catalog to be injected into systemInstruction.
func modeInjectsCatalog(mode string) bool {
	return mode == McpDiscoveryModePrompt || mode == McpDiscoveryModeBoth
}

// resolveMcpAggregatorName returns the effective MCP aggregator function
// name for this request. Resolution order:
//
//  1. Per-account credential `mcp_aggregator_name` (if set + valid)
//  2. Global setting SettingKeyAntigravityNativeMcpAggregatorName
//     (cached, 60s TTL, validated)
//  3. Built-in default "call_mcp_tool" (agy parity)
//
// Invalid per-account values fall through to global; invalid global
// values fall through to default. This keeps the gateway robust against
// typos at either layer.
func (s *AntigravityNativeGatewayService) resolveMcpAggregatorName(ctx context.Context, account *Account) string {
	// Per-account override has highest priority.
	if account != nil {
		raw, _ := account.Credentials["mcp_aggregator_name"].(string)
		raw = strings.TrimSpace(raw)
		if raw != "" && isValidMcpAggregatorName(raw) {
			return raw
		}
	}
	// Global default via cached setting.
	if s.settingService != nil {
		if name := s.settingService.GetAntigravityNativeMcpAggregatorName(ctx); name != "" {
			return name
		}
	}
	return defaultMcpAggregatorName
}

// IsModelSupported reports whether a model name is one antigravity_native
// serves: a current family name or one of its tiers.
func (s *AntigravityNativeGatewayService) IsModelSupported(requestedModel string) bool {
	return agynative.IsServed(requestedModel)
}

// resolveProxyURL returns the proxy URL string for an account, or "" if none.
func (s *AntigravityNativeGatewayService) resolveProxyURL(ctx context.Context, account *Account) string {
	if account == nil || account.ProxyID == nil {
		return ""
	}
	p, err := s.proxyRepo.GetByID(ctx, *account.ProxyID)
	if err != nil || p == nil {
		return ""
	}
	return p.URL()
}

func nativeCredentialFingerprint(credentials map[string]any) ([sha256.Size]byte, error) {
	raw, err := json.Marshal(credentials)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// getClient returns a cached or freshly-built agymimic Client for an account.
// Rebuilds if the proxy URL or credentials changed since last build.
func (s *AntigravityNativeGatewayService) getClient(ctx context.Context, account *Account) (*api.Client, error) {
	cli, _, err := s.clientFor(ctx, account)
	return cli, err
}

// clientFor is getClient that also returns the account's proxy URL.
func (s *AntigravityNativeGatewayService) clientFor(ctx context.Context, account *Account) (*api.Client, string, error) {
	if account == nil {
		return nil, "", fmt.Errorf("native: nil account")
	}
	proxyURL := s.resolveProxyURL(ctx, account)
	credentialFingerprint, err := nativeCredentialFingerprint(account.Credentials)
	if err != nil {
		return nil, "", fmt.Errorf("native: fingerprint credentials: %w", err)
	}

	s.clientCacheMu.RLock()
	entry, ok := s.clientCache[account.ID]
	s.clientCacheMu.RUnlock()
	if ok && entry.proxyURL == proxyURL && entry.credentialFingerprint == credentialFingerprint {
		return entry.client, proxyURL, nil
	}

	tokens := TokensFromCredentials(account.Credentials)
	if tokens.AccessToken == "" && tokens.RefreshToken == "" {
		return nil, "", fmt.Errorf("native: account %d has no credentials", account.ID)
	}
	cli, err := agynative.NewAPIClient(tokens, proxyURL, 0)
	if err != nil {
		return nil, "", fmt.Errorf("native: build client: %w", err)
	}

	s.clientCacheMu.Lock()
	s.clientCache[account.ID] = &nativeCacheEntry{
		client:                cli,
		proxyURL:              proxyURL,
		credentialFingerprint: credentialFingerprint,
		updatedAt:             time.Now(),
	}
	s.clientCacheMu.Unlock()
	return cli, proxyURL, nil
}

// nativeModelNotServedMessage is the local 404 text for a model this platform
// does not serve.
func nativeModelNotServedMessage(model string) string {
	return fmt.Sprintf("model %q is not served by antigravity_native; available models: %s (exact tiers: <model>-low|-medium|-high, xhigh for gemini-4-neon and gemini-4-hydrogen)",
		model, strings.Join(agynative.FamilyNames(), ", "))
}

// prepareNativeGeneration bootstraps the account on first use and picks the
// SKU sent for wireModel. A non-nil error ends the attempt: the caller went
// away, or the account's catalog shows it cannot serve the model (remembered,
// so the account is skipped for this model until the entry expires).
func (s *AntigravityNativeGatewayService) prepareNativeGeneration(
	ctx context.Context,
	account *Account,
	cli *api.Client,
	proxyURL, wireModel string,
	anthropicShape bool,
) (*nativeAccount, *agent.SKU, error) {
	acct, err := s.agent.prepare(ctx, account, cli, proxyURL)
	if err != nil {
		return nil, nil, err
	}
	sku, offered := nativeSKU(acct.catalog, wireModel)
	if !offered {
		s.modelAvailability.markUnavailable(account.ID, wireModel, time.Now())
		slog.InfoContext(ctx, "native: account catalog does not offer the model",
			slog.Int64("account_id", account.ID),
			slog.String("wire_model", wireModel))
		return nil, nil, nativeModelUnavailableError(wireModel, anthropicShape)
	}
	return acct, sku, nil
}

// nativeGenerate sends one generation and returns the stream read whole, as
// a non-streaming v1internal answer. A non-200 answer comes back as an
// *UpstreamFailoverError carrying the upstream body.
type nativeGenerateFunc func(ctx context.Context, body []byte) ([]byte, error)

func (s *AntigravityNativeGatewayService) nativeGenerator(cli *api.Client, acct *nativeAccount, sku *agent.SKU, convKey string) nativeGenerateFunc {
	return func(ctx context.Context, body []byte) ([]byte, error) {
		resp, _, tcall, err := s.agent.send(ctx, cli, acct, sku, body, convKey)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			return raw, &UpstreamFailoverError{
				StatusCode:             resp.StatusCode,
				ResponseBody:           raw,
				ResponseHeaders:        resp.Header,
				PassthroughVerbatim:    true,
				RetryableOnSameAccount: false,
			}
		}
		return readNativeStream(s.telemetryResponse(resp, tcall))
	}
}

// ForwardGemini handles Gemini-format requests (the native happy path).
//
// Signature mirrors AntigravityGatewayService.ForwardGemini so the dispatch
// layer can swap services purely by checking account.Platform.
func (s *AntigravityNativeGatewayService) ForwardGemini(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	originalModel string,
	action string,
	stream bool,
	body []byte,
	isStickySession bool,
	opts ...NativeForwardOption,
) (*ForwardResult, error) {
	if account == nil {
		return nil, fmt.Errorf("native gemini: nil account")
	}
	if account.Platform != domain.PlatformAntigravityNative {
		return nil, fmt.Errorf("native gemini: wrong platform %q", account.Platform)
	}
	forwardOpts := applyNativeForwardOptions(opts)

	// Resolve the wire model before anything account-specific: only agy's
	// current families are served, and a removed or unknown model gets a
	// local 404 without contacting upstream. The account's mapping may alias
	// a custom name to a served model; the body's thinking level picks the
	// tier of a family name.
	publicModel := originalModel
	if mapped := mapAntigravityModel(account, originalModel); mapped != "" {
		publicModel = mapped
	}
	wireModel, served := agynative.ResolveModel(publicModel, nativeGeminiBodyEffort(body))
	if !served {
		slog.WarnContext(ctx, "native: model not served",
			slog.Int64("account_id", account.ID),
			slog.String("model", originalModel),
			slog.String("mapped_model", publicModel))
		return nil, writeGeminiProtocolError(c, http.StatusNotFound, "NOT_FOUND", nativeModelNotServedMessage(originalModel))
	}

	// Skip an account upstream already said cannot see this model.
	if s.modelAvailability.isUnavailable(account.ID, wireModel, time.Now()) {
		return nil, nativeModelUnavailableError(wireModel, false)
	}

	// Proactive re-auth check — skip accounts the dashboard's USAGE
	// WINDOWS already flags as "Re-auth Required" (needs_reauth
	// populated by the periodic quota fetch on HTTP 401 / invalid_grant).
	// pauseAccountForReauth persists account.Status='error' so the
	// selector's IsSchedulable() skips this account on subsequent
	// SelectAccountForModel calls. Failover on this request rotates
	// via the UpstreamFailoverError{401} below.
	if s.nativeIsReauthRequired(account.ID) {
		s.pauseAccountForReauth(ctx, account, "USAGE WINDOWS snapshot flagged needs_reauth", nil)
		body := []byte(`{"error":{"code":401,"message":"Antigravity native account needs re-authentication.","status":"UNAUTHENTICATED"}}`)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusUnauthorized,
			ResponseBody:           body,
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
		}
	}

	// Proactive USAGE WINDOWS check — read the same in-memory cache
	// the dashboard renders. If ANY family-mate of the requested
	// model is at 100 % with reset time still in the future, DO NOT
	// call upstream: mark the account rate-limited (SetRateLimited
	// touches account.RateLimitedAt so the next SelectAccountForModel
	// naturally skips this account), then return
	// UpstreamFailoverError{429} so the current-request failover loop
	// rotates to a healthy account.
	//
	// The 429 body is Google's canonical RESOURCE_EXHAUSTED shape —
	// PassthroughVerbatim=false + the wrapper below only surfaces if
	// the entire failover loop is exhausted (all accounts rate
	// limited); in that terminal case the loop's per-platform error
	// mapping produces the client-facing text, not this body.
	if s.nativeIsFamilyExhausted(account.ID, originalModel) {
		resetAt := s.nativeFamilyResetForModel(account.ID, originalModel)
		if !resetAt.IsZero() && s.accountRepo != nil {
			if err := s.accountRepo.SetRateLimited(ctx, account.ID, resetAt); err != nil {
				slog.WarnContext(ctx, "native: SetRateLimited failed",
					slog.Int64("account_id", account.ID),
					slog.String("error", err.Error()))
			} else {
				slog.InfoContext(ctx, "native: proactive family exhaustion → SetRateLimited",
					slog.Int64("account_id", account.ID),
					slog.String("model", originalModel),
					slog.String("family", nativeFamilyForModel(originalModel)),
					slog.Time("reset_at", resetAt))
			}
		}
		body := []byte(`{"error":{"code":429,"message":"Individual quota reached. Please upgrade your subscription to increase your limits.","status":"RESOURCE_EXHAUSTED"}}`)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusTooManyRequests,
			ResponseBody:           body,
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
		}
	}

	cli, proxyURL, err := s.clientFor(ctx, account)
	if err != nil {
		// Pre-2026-06-18: returned the raw error here. The gateway
		// handler's failover loop only engages on *UpstreamFailoverError,
		// so a raw error caused the handler's "else" branch (no response
		// written) → gin returned 200 + Content-Length: 0 to the client.
		// Hindsight's google.genai SDK then materialised this as an
		// all-empty GenerateContentResponse, indistinguishable from a
		// safety block. Wrap as failover so either (a) we hop to another
		// account in the same group, or (b) the exhaustion path writes
		// a real error body. classifyNativeUpstreamErr decides the
		// shape — OAuth refresh failures get 401 + verbatim body so
		// admins see "invalid_grant"; everything else gets a 502.
		uErr := classifyNativeUpstreamErr(err, "getClient")
		if uErr.StatusCode == http.StatusUnauthorized {
			// invalid_grant → OAuth token dead. Persist so subsequent
			// selections skip this account until an operator re-runs
			// the OAuth flow.
			s.pauseAccountForReauth(ctx, account, err.Error(), uErr.ResponseBody)
		}
		return nil, uErr
	}

	// Like agy: the account's start-up calls run before its first
	// generation, and its catalog decides whether it serves the model.
	acct, sku, err := s.prepareNativeGeneration(ctx, account, cli, proxyURL, wireModel, false)
	if err != nil {
		return nil, err
	}

	// Run the tool-list preprocessing pipeline (schema normalize +
	// optional call_mcp_tool aggregator + agy_list_tools decl injection
	// + MCP catalog injection). Behavior is driven by the global
	// discovery mode setting:
	//
	//   "prompt"    — full catalog in systemInstruction, NO agy_list_tools decl
	//   "list_tool" — minimal hint catalog, agy_list_tools decl present
	//   "both"      — full catalog + agy_list_tools decl (recommended)
	//
	// The agy_list_tools decl is added upfront (NOT inside the loop) so
	// the model can see it on the very first turn and choose to call it
	// for discovery — fixing the chicken-and-egg where prior versions
	// only declared it inside an already-running loop.
	// Tool AGGREGATION/INJECTION is Gemini-specific behavior: the MCP
	// catalog text, the call_mcp_tool aggregator declaration and the
	// agy_list_tools discovery tool are all sub2api inventions layered on
	// top of Gemini requests. Non-Gemini families served by the same
	// cloudcode-pa endpoint (Claude) must NOT receive them:
	// real agy.exe sends those models a plain request whose only tools are
	// the caller's own declarations. Disabling the aggregator here keeps
	// SDK-shape normalization and JSON-Schema conversion (both required
	// for upstream acceptance) while skipping every injection branch,
	// which is gated on useAggregator.
	useAggregator := accountToolAggregatorEnabled(account) && !nativeSkipsToolInjection(wireModel)
	aggregatorName := s.resolveMcpAggregatorName(ctx, account)
	discoveryMode := s.resolveMcpDiscoveryMode(ctx)
	toolCallMode := s.resolveToolCallMode(ctx)
	body, toolReport, err := preprocessNativeBody(body, useAggregator, aggregatorName, discoveryMode, toolCallMode)
	if err != nil {
		return nil, fmt.Errorf("native gemini: tool preprocess: %w", err)
	}

	// Reject the one client-side shape upstream always refuses, before burning
	// an account on it: a conversation ending in a model turn that is not a
	// tool result. See native_request_shape.go for the probe matrix.
	if endsWithModelTurn, shape := geminiRequestEndsWithModelTurn(body); endsWithModelTurn {
		slog.WarnContext(ctx, "native: rejecting request ending with a model turn",
			slog.Int64("account_id", account.ID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.String("last_turn", shape))
		return nil, writeGeminiProtocolError(c, http.StatusBadRequest, "INVALID_ARGUMENT", nativeTrailingModelTurnMessage)
	}
	convKey := acct.conversationKeyFor(forwardOpts, body)

	// One-line per-request summary so any later failure can be
	// correlated by account_id + model. Keep this at INFO so it lands
	// in docker logs sub2api without bumping global log level.
	slog.InfoContext(ctx, "native: request preprocessed",
		slog.Int64("account_id", account.ID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.Bool("stream", stream),
		slog.String("tool_call_mode", toolCallMode),
		slog.String("discovery_mode", discoveryMode),
		slog.String("aggregator_name", aggregatorName),
		slog.Bool("aggregator_on", toolReport.AggregatorOn),
		slog.Int("mcp_tools_count", len(toolReport.McpTools)),
		slog.Int("builtin_tools_count", len(toolReport.BuiltinTools)),
		slog.Int("schemas_normalized", toolReport.Normalized),
		// Sample of mcp tool names actually hidden behind the
		// aggregator (first 10). Lets `docker logs sub2api | grep
		// 'native: request preprocessed'` answer "WHICH mcp tools
		// got collapsed?" without re-running the request.
		slog.Any("mcp_names_sample", sampleMcpHandleNames(toolReport.McpTools, 10)),
		slog.Any("builtin_names_sample", sampleStrings(toolReport.BuiltinTools, 10)))

	// agy_list_tools transparent discovery loop. Fires ONLY in agy_mimic
	// mode where mcp__* tools are stripped from the upstream declarations
	// and the only way the model can reach an MCP server is through the
	// call_mcp_tool aggregator. In that world the discovery roundtrip
	// (catalog-as-functionResponse) is genuinely useful.
	//
	// In single_name mode the model sees every mcp__<server>_<tool> tool
	// directly in the declarations — discovery is redundant. Running the
	// loop anyway would force every request through a buffered upstream
	// call (the loop reads each stream whole)
	// + a single-event SSE flush, killing token-by-token streaming for
	// the client. We saw this break omp's "thinking stream" UX even on
	// requests where the model never called agy_list_tools.
	//
	// Conditions to fire: agy_mimic mode AND discovery_mode declares the
	// list-tool AND aggregator is on AND at least one mcp__* tool was
	// hidden behind the aggregator. The decl itself is already present
	// in the request body from preprocessing; the loop just intercepts
	// the model's call, synthesizes a functionResponse, and re-issues.
	if toolCallMode == ToolCallModeAgyMimic && modeDeclaresListTool(discoveryMode) && toolReport.AggregatorOn && len(toolReport.McpTools) > 0 {
		startTime := time.Now()
		finalResp, iters, loopErr := s.resolveAgyListToolsLoop(ctx, s.nativeGenerator(cli, acct, sku, convKey), body, toolReport)
		if loopErr == nil {
			slog.InfoContext(ctx, "native: agy_list_tools loop completed",
				slog.Int64("account_id", account.ID),
				slog.String("mode", discoveryMode),
				slog.Int("iterations", iters))
			// Defense-in-depth: strip any lingering agy_list_tools call
			// from the final response before back-translation. The loop
			// already handles this in normal flow, but a budget-exhausted
			// final iteration could still contain it if the model ignored
			// the budget-exhausted hint.
			finalResp = stripAgyListToolsFromResponse(finalResp)
			finalResp = rewriteAggregatedFunctionCalls(finalResp, toolReport)
			return s.flushBufferedNativeResponse(ctx, c, account, body, finalResp, startTime, originalModel, wireModel, toolReport, stream, iters)
		}
		if _, isFailover := loopErr.(*UpstreamFailoverError); isFailover {
			return nil, loopErr
		}
		slog.WarnContext(ctx, "native: agy_list_tools loop failed, falling back to normal streaming",
			slog.Int64("account_id", account.ID),
			slog.String("err", loopErr.Error()))
	}

	// Arm the play uploader with THIS account's token + proxy, then send:
	// the telemetry observation starts inside send, with the ids the
	// envelope carries.
	s.armNativeTelemetryUploader(ctx, acct, cli, proxyURL)
	s.nativeTelemetryStartupBatch(acct)
	startTime := time.Now()
	resp, envelope, tcall, err := s.agent.send(ctx, cli, acct, sku, body, convKey)
	if err != nil {
		var reqErr *nativeRequestError
		if errors.As(err, &reqErr) {
			return nil, writeGeminiProtocolError(c, http.StatusBadRequest, "INVALID_ARGUMENT", reqErr.Error())
		}
		// Same rationale as the getClient wrap above. RawRequest's most
		// common failure mode in practice is the agymimic client's
		// internal token refresh returning `400 invalid_grant` — that
		// must surface as 401 to the client (and NOT silently 200-empty)
		// so the admin re-authenticates the account.
		uErr := classifyNativeUpstreamErr(err, "upstream")
		if uErr.StatusCode == http.StatusUnauthorized {
			s.pauseAccountForReauth(ctx, account, err.Error(), uErr.ResponseBody)
		}
		return nil, uErr
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		logNativeUpstreamError(ctx, account.ID, originalModel, wireModel, action, stream, resp.StatusCode, resp.Header, raw, envelope)

		// If upstream rejected our advertised Antigravity version, kick
		// the fingerprint refresher out of its 6 h slumber so the NEXT
		// request uses the fresh manifest. The current request still
		// surfaces the error to the caller — we don't auto-retry here
		// because envelope/headers were already serialized with the old
		// version. The gateway handler's failover loop (or the client's
		// next request) picks up the refreshed value.
		if isAntigravityVersionRejection(resp.StatusCode, raw) {
			slog.WarnContext(ctx, "native: upstream rejected version, forcing fingerprint refresh",
				slog.Int64("account_id", account.ID),
				slog.Int("status", resp.StatusCode))
			fingerprint.ForceRefresh()
		}

		// 403 PERMISSION_DENIED — pause account so the failover loop
		// stops cycling through dead accounts and the operator sees the
		// reason in the admin UI. ratelimit_service.handleAntigravity403
		// does this for the legacy backend; we mirror it here for native
		// (which doesn't go through the same rate-limit path because
		// agymimic owns the upstream call).
		if resp.StatusCode == http.StatusForbidden {
			upstreamMsg := extractAgyErrorMessage(raw)
			fbType := classifyForbiddenType(string(raw))
			switch fbType {
			case forbiddenTypeValidation:
				validationURL := extractValidationURL(string(raw))
				s.pauseAccountForValidation(ctx, account, upstreamMsg, raw, validationURL)
			case forbiddenTypeViolation:
				s.pauseAccountForViolation(ctx, account, upstreamMsg, raw)
			}
		}

		// 400 / 401 with re-auth signal → persist account.Status='error'
		// so future SelectAccountForModel calls skip this account. The
		// invalid_grant path in classifyNativeUpstreamErr handles SDK-
		// level auth failures; this branch handles upstream JSON bodies
		// that indicate the OAuth session is dead ("Re-auth Required" /
		// "reauth" / "invalid_grant"). Failover on this request still
		// rotates via the UpstreamFailoverError below.
		if (resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized) &&
			nativeBodyIndicatesReauth(raw) {
			s.pauseAccountForReauth(ctx, account, extractAgyErrorMessage(raw), raw)
		}

		// 429 → update the USAGE WINDOWS in-memory cache with the
		// failing model at 100 % + parsed reset time. Same cache the
		// dashboard reads AND our proactive check (nativeIsFamilyExhausted)
		// consults on the next request. No STATUS badges, no Extra
		// writes — cache IS the source of truth. Reset priority via
		// ParseGeminiRateLimitResetTime (structured retryDelay +
		// quotaResetDelay + "Please retry in Xs" + "Resets in Xh Ym Zs")
		// → ApplyCustom429Policy → default cooldown.
		if resp.StatusCode == http.StatusTooManyRequests {
			s.nativeMarkFamilyExhaustedInCache(ctx, account, originalModel, raw)
		}
		kind := FailoverKindUnspecified
		if nativeUpstreamModelNotFound(resp.StatusCode, raw) {
			s.modelAvailability.markUnavailable(account.ID, wireModel, time.Now())
			kind = FailoverKindModelUnavailable
		}
		return nil, &UpstreamFailoverError{
			StatusCode:             resp.StatusCode,
			ResponseBody:           raw,
			ResponseHeaders:        resp.Header,
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: isAntigravityVersionRejection(resp.StatusCode, raw),
			Kind:                   kind,
		}
	}

	if stream {
		return s.streamGeminiToClient(ctx, c, account.ID, s.telemetryResponse(resp, tcall), startTime, originalModel, wireModel, toolReport)
	}
	// agy only streams; a non-streaming client gets the stream read whole.
	raw, readErr := readNativeStream(s.telemetryResponse(resp, tcall))
	if readErr != nil {
		return nil, nativeUnreadableBodyError()
	}
	return s.passNonStreamingGemini(ctx, c, account.ID, raw, startTime, originalModel, wireModel, action, envelope, toolReport)
}

// Forward (Anthropic /v1/messages) lives in antigravity_native_claude.go.

// ────────────────────────────────────────────────────────────────────────────
// helpers
// ────────────────────────────────────────────────────────────────────────────

// classifyNativeUpstreamErr wraps a non-HTTP error from the agymimic
// pipeline (getClient, RawRequest) as an *UpstreamFailoverError so the
// gateway handler's failover loop and exhaustion path can produce a
// real client response — never the silent 200/empty that the handler's
// "ForwardNative already wrote the response" branch produces for naked
// fmt.Errorf.
//
// Stage is "getClient" or "upstream" — included only in the error chain
// (.Error() output) for diagnostics; the wire response uses StatusCode
// + ResponseBody.
//
// Classification:
//
//   - "invalid_grant" anywhere in the error → 401 UNAUTHENTICATED with a
//     Google-format body. The account's OAuth refresh_token is dead and
//     no further request will succeed until an admin re-authenticates
//     it. RetryableOnSameAccount=false so the failover loop hops to the
//     next native account in the group instead of retrying this one.
//   - everything else → 502 Bad Gateway, RetryableOnSameAccount=true so
//     transient network / DNS / TLS hiccups get a retry on the same
//     account before being demoted.
//
// PassthroughVerbatim is on for both so the exhaustion path forwards
// the real diagnostic to the client (and to chat-history logging) rather
// than masking it with a generic error.
func classifyNativeUpstreamErr(err error, stage string) *UpstreamFailoverError {
	msg := err.Error()
	isInvalidGrant := strings.Contains(msg, "invalid_grant")
	status := http.StatusBadGateway
	body := fmt.Sprintf(
		`{"error":{"code":502,"message":"Antigravity native upstream %s failed: %s","status":"UNAVAILABLE"}}`,
		stage, jsonEscape(msg),
	)
	retryable := true
	if isInvalidGrant {
		status = http.StatusUnauthorized
		body = fmt.Sprintf(
			`{"error":{"code":401,"message":"Antigravity native OAuth refresh failed — account needs re-authentication: %s","status":"UNAUTHENTICATED"}}`,
			jsonEscape(msg),
		)
		retryable = false
	}
	return &UpstreamFailoverError{
		StatusCode:             status,
		ResponseBody:           []byte(body),
		ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
		PassthroughVerbatim:    true,
		RetryableOnSameAccount: retryable,
	}
}

// jsonEscape returns s with the four characters that break a JSON string
// literal (backslash, double-quote, CR, LF) escaped. Used only by
// classifyNativeUpstreamErr's fmt.Sprintf'd error body — proper json.Marshal
// would round-trip via a map[string]any which is overkill for a one-field
// error envelope.
func jsonEscape(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	s = strings.ReplaceAll(s, "\r", `\r`)
	return s
}

// nativeUnreadableBodyError is the failover answer when the upstream stream
// could not be read to its end.
func nativeUnreadableBodyError() *UpstreamFailoverError {
	return &UpstreamFailoverError{
		StatusCode:             http.StatusBadGateway,
		ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream response body could not be read","status":"UNAVAILABLE"}}`),
		ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
		PassthroughVerbatim:    true,
		RetryableOnSameAccount: true,
	}
}

// isPrebuiltNativeEnvelope reports whether a client sent a ready v1internal
// envelope (userAgent "antigravity"); it is passed through as is.
func isPrebuiltNativeEnvelope(body []byte) bool {
	return len(body) > 0 && gjson.ValidBytes(body) &&
		strings.EqualFold(gjson.GetBytes(body, "userAgent").String(), "antigravity")
}

// syncPrebuiltNativeEnvelope returns a client-built envelope byte for byte
// when it already names model. A semantic retry that lowered the tier gets
// the new model and that tier's own thinkingLevel.
func syncPrebuiltNativeEnvelope(body []byte, model string) ([]byte, error) {
	if gjson.GetBytes(body, "model").String() == model {
		return body, nil
	}
	out, err := sjson.SetBytes(body, "model", model)
	if err != nil {
		return nil, fmt.Errorf("set prebuilt envelope model: %w", err)
	}
	return antigravity.NormalizeLevelTierBody(out, model), nil
}

// streamGeminiToClient pipes the upstream SSE body to the gin client and
// extracts usage metadata from the final chunk.
func (s *AntigravityNativeGatewayService) streamGeminiToClient(
	ctx context.Context,
	c *gin.Context,
	accountID int64,
	resp *http.Response,
	startTime time.Time,
	originalModel, wireModel string,
	toolReport toolPrepReport,
) (*ForwardResult, error) {
	// Headers are written lazily inside the loop on the first upstream
	// byte. Pre-committing them here would block the failover loop from
	// retrying when upstream returns 200 OK with an empty body — gin
	// auto-writes status 200 on the first c.Writer.Write so we don't
	// need an explicit WriteHeader call.
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	flusher, _ := c.Writer.(http.Flusher)

	result := &ForwardResult{
		Model:         originalModel,
		UpstreamModel: wireModel,
		Stream:        true,
	}

	buf := make([]byte, 0, 8192)
	chunkBuf := make([]byte, 8192)
	first := true
	var firstTokenMs int
	var lastChunkPayload []byte // last unwrapped JSON payload, used for end-of-stream anomaly inspection
	// Stream-wide signals — must be accumulated across all chunks because the
	// final chunk almost always has empty `text` + a thoughtSignature + STOP.
	// Thought parts are not client-visible answer content: a STOP response that
	// contains only thoughts must remain uncommitted so the handler can fail over.
	streamSawText := false
	streamSawFunctionCall := false
	streamSawFinishReason := false
	streamFinishReason := ""
	streamEmptyArgsFn := ""
	// Hold the thought-only prefix until usable answer text or a function call
	// arrives. This is the only safe window for account failover: once any SSE
	// byte reaches the client, retrying would splice two streams together.
	// Bound the buffer so unusually large reasoning traces cannot consume
	// unbounded memory; above the cap we preserve streaming and stop promising
	// semantic-empty failover for that response.
	const semanticPrecommitLimit = 1 << 20
	var semanticPrecommit bytes.Buffer
	// `first` tracks "any byte received from upstream" — drives the
	// firstTokenMs latency metric. `headersCommitted` tracks "any byte
	// written to the gin client" — the only semantic that matters for
	// pre-flush failover decisions.
	headersCommitted := false
	for {
		n, readErr := resp.Body.Read(chunkBuf)
		if n > 0 {
			if first {
				first = false
				firstTokenMs = int(time.Since(startTime).Milliseconds())
				result.FirstTokenMs = &firstTokenMs
			}
			buf = append(buf, chunkBuf[:n]...)
			// flush by-line so SSE framing stays intact.
			// Each SSE line carries the agymimic envelope `{response: {candidates,
			// usageMetadata, ...}}`. Standard Gemini SDKs (@google/genai etc.)
			// expect the candidates payload at the top level — strip the
			// `response` wrapper before forwarding so client parsers don't see
			// an empty `candidates` array and report 0 tokens / no content.
			for {
				idx := bytes.IndexByte(buf, '\n')
				if idx < 0 {
					break
				}
				line := buf[:idx+1]
				buf = buf[idx+1:]
				out := unwrapAgyResponseEnvelopeLine(line)
				// Back-translate call_mcp_tool function calls in this SSE
				// chunk so omp sees the original mcp__<server>_<tool>
				// function name + the inner Arguments object. No-op when
				// aggregator is off or no MCP tools were hidden.
				out = rewriteSSELineFunctionCalls(out, toolReport)

				// If we haven't sent ANY bytes yet AND this chunk carries
				// a version-rejection payload, kick the refresher and
				// return a clean failover error. After the first byte is
				// flushed we're committed (streaming SSE can't undo) —
				// just trigger refresh so the next request lands clean.
				if isVersionRejectionPayload(out) {
					slog.WarnContext(ctx, "native: version-rejection text in SSE chunk, forcing fingerprint refresh",
						slog.Int64("account_id", accountID),
						slog.Bool("any_bytes_sent", headersCommitted))
					fingerprint.ForceRefresh()
					// Drain the rest of the body whether or not bytes
					// were already sent — we can't unsend what's gone
					// but we MUST stop polluting the stream with the
					// rejection text. The user retrying on the same
					// account will get the refreshed fingerprint.
					_, _ = io.Copy(io.Discard, resp.Body)
					if !headersCommitted {
						return nil, &UpstreamFailoverError{
							StatusCode:             http.StatusBadRequest,
							ResponseBody:           out,
							ResponseHeaders:        resp.Header,
							PassthroughVerbatim:    false,
							RetryableOnSameAccount: true,
						}
					}
					// Bytes already flushed — abort the stream cleanly.
					// finalize what we have and let the client surface a
					// truncated response; retrying yields the refreshed
					// version. Better than writing the rejection text
					// into the client's transcript.
					// (We could add an UpstreamVersionRejection field to
					// ForwardResult later if accounting wants to flag
					// the request — for now the slog WARN above is the
					// audit trail.)
					return s.finalizeResult(result, startTime), nil
				}

				// 200-OK-with-429-inside-SSE guard. cloudcode-pa
				// occasionally returns HTTP 200 but with an error event
				// as the first SSE payload (e.g. quota check failed
				// after the response started). If we let the bytes
				// through, c.Writer.Write commits the 200 OK headers
				// and the failover loop can no longer rotate. Catch it
				// pre-flush and surface as UpstreamFailoverError so the
				// loop switches accounts. Symmetric to the version-
				// rejection guard above.
				//
				// HTTP-level 429 is caught earlier in ForwardGemini's
				// non-200 branch; this branch only fires for the rare
				// "200 with error body" anomaly.
				if isUpstreamRateLimitPayload(out) {
					slog.WarnContext(ctx, "native: rate-limit error inside 200-OK SSE stream",
						slog.Int64("account_id", accountID),
						slog.String("model", originalModel),
						slog.String("wire_model", wireModel),
						slog.Bool("any_bytes_sent", headersCommitted),
					)
					_, _ = io.Copy(io.Discard, resp.Body)
					// Same cache mark as the HTTP-429 branch — fetch
					// account by ID (SSE inner loop only has the ID).
					if s.accountRepo != nil {
						if acc, gerr := s.accountRepo.GetByID(ctx, accountID); gerr == nil && acc != nil {
							s.nativeMarkFamilyExhaustedInCache(ctx, acc, originalModel, out)
						}
					}
					if !headersCommitted {
						// No bytes written yet — failover can still
						// rotate. Mark as HTTP 429 + PassthroughVerbatim
						// so the loop's switch path treats it the same
						// as a real HTTP 429.
						return nil, &UpstreamFailoverError{
							StatusCode:             http.StatusTooManyRequests,
							ResponseBody:           out,
							ResponseHeaders:        resp.Header,
							PassthroughVerbatim:    true,
							RetryableOnSameAccount: false,
						}
					}
					// Bytes already on the wire — can't rotate. Let
					// the loop end naturally; the synthetic-terminator
					// path at function tail will emit a finishReason so
					// the client SDK closes cleanly instead of raising
					// "stream ended without finish reason".
					return s.finalizeResult(result, startTime), nil
				}

				if payload := extractDataPayload(out); len(payload) > 0 {
					lastChunkPayload = append(lastChunkPayload[:0], payload...)
					sawText, sawFn, emptyArgsFn := inspectStreamChunk(payload)
					if sawText {
						streamSawText = true
					}
					if sawFn {
						streamSawFunctionCall = true
					}
					if emptyArgsFn != "" && streamEmptyArgsFn == "" {
						streamEmptyArgsFn = emptyArgsFn
					}
					if finishReason := payloadFinishReason(payload); finishReason != "" {
						streamSawFinishReason = true
						streamFinishReason = finishReason
					}
				}
				if u := extractGeminiUsageFromSSELine(line); u != nil {
					result.Usage.InputTokens = u.PromptTokens
					result.Usage.OutputTokens = u.CandidateTokens
					if u.ModelVersion != "" {
						result.UpstreamModel = u.ModelVersion
					}
				}

				if !headersCommitted {
					_, _ = semanticPrecommit.Write(out)
					if !streamSawText && !streamSawFunctionCall && semanticPrecommit.Len() <= semanticPrecommitLimit {
						continue
					}
					if !streamSawText && !streamSawFunctionCall {
						slog.WarnContext(ctx, "native: semantic precommit buffer limit reached — preserving stream",
							slog.Int64("account_id", accountID),
							slog.String("model", originalModel),
							slog.String("wire_model", wireModel),
							slog.Int("buffered_bytes", semanticPrecommit.Len()))
					}
					out = append([]byte(nil), semanticPrecommit.Bytes()...)
					semanticPrecommit.Reset()
				}
				if _, wErr := c.Writer.Write(out); wErr != nil {
					result.ClientDisconnect = true
					_, _ = io.Copy(io.Discard, resp.Body)
					return s.finalizeResult(result, startTime), nil
				}
				// First successful Write — gin has now committed the
				// 200 OK headers. From this point on, failover is unsafe.
				headersCommitted = true
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				if len(buf) > 0 {
					tail := unwrapAgyResponseEnvelopeLine(buf)
					tail = rewriteSSELineFunctionCalls(tail, toolReport)
					if payload := extractDataPayload(tail); len(payload) > 0 {
						lastChunkPayload = append(lastChunkPayload[:0], payload...)
						sawText, sawFn, emptyArgsFn := inspectStreamChunk(payload)
						if sawText {
							streamSawText = true
						}
						if sawFn {
							streamSawFunctionCall = true
						}
						if emptyArgsFn != "" && streamEmptyArgsFn == "" {
							streamEmptyArgsFn = emptyArgsFn
						}
						if finishReason := payloadFinishReason(payload); finishReason != "" {
							streamSawFinishReason = true
							streamFinishReason = finishReason
						}
					}
					if u := extractGeminiUsageFromSSELine(buf); u != nil {
						result.Usage.InputTokens = u.PromptTokens
						result.Usage.OutputTokens = u.CandidateTokens
						if u.ModelVersion != "" {
							result.UpstreamModel = u.ModelVersion
						}
					}
					if !headersCommitted {
						_, _ = semanticPrecommit.Write(tail)
						if streamSawText || streamSawFunctionCall || semanticPrecommit.Len() > semanticPrecommitLimit {
							tail = append([]byte(nil), semanticPrecommit.Bytes()...)
							semanticPrecommit.Reset()
							_, _ = c.Writer.Write(tail)
							headersCommitted = true
						}
					} else {
						_, _ = c.Writer.Write(tail)
					}
					if headersCommitted && flusher != nil {
						flusher.Flush()
					}
				}
				if first {
					// Upstream returned 200 OK but the body was empty
					// (zero bytes received before EOF). Headers were
					// NOT yet committed because we deferred WriteHeader
					// until the first upstream byte, so the failover
					// loop is still free to retry on another account.
					slog.WarnContext(ctx, "native: upstream 200 with empty stream body — failing over",
						slog.Int64("account_id", accountID),
						slog.String("model", originalModel),
						slog.String("wire_model", wireModel),
					)
					recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), true)
					return nil, &UpstreamFailoverError{
						StatusCode:             http.StatusBadGateway,
						ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream returned 200 with empty stream body","status":"UNAVAILABLE"}}`),
						ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
						PassthroughVerbatim:    true,
						RetryableOnSameAccount: true,
						Kind:                   FailoverKindSemanticEmpty,
					}
				}
				break
			}
			// Non-EOF read error mid-stream. Headers + SSE chunks are
			// already on the wire — we cannot fail over here (client
			// state is committed). Returning an error sends the failover
			// loop on a doomed retry whose response can't replace bytes
			// already on the wire; the client ends up with a half-stream
			// missing finishReason and raises
			// "Google API stream ended without a finish reason".
			// Log + fall through so the synthetic terminator below fires
			// and the SDK closes cleanly.
			slog.WarnContext(ctx, "native: upstream stream read error — synthesizing terminator",
				slog.Int64("account_id", accountID),
				slog.String("model", originalModel),
				slog.String("wire_model", wireModel),
				slog.String("error", readErr.Error()),
				slog.Bool("any_bytes_sent", !first),
				slog.Bool("saw_finish_reason", streamSawFinishReason),
			)
			break
		}
	}
	// Upstream completed without client-visible answer text or a tool call.
	// STOP and truncated no-finish streams are retryable semantic empties.
	// Other terminal reasons (SAFETY, RECITATION, etc.) are meaningful Gemini
	// responses and must pass through unchanged.
	if !headersCommitted && isNativeSemanticEmptyCompletion(streamSawText, streamSawFunctionCall, streamFinishReason) {
		slog.WarnContext(ctx, "native: upstream STOP without usable content — failing over",
			slog.Int64("account_id", accountID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.String("finish_reason", streamFinishReason),
			slog.Int("buffered_bytes", semanticPrecommit.Len()),
			slog.String("failover_kind", FailoverKindSemanticEmpty.String()))
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, true, lastChunkPayload,
			"stop_without_content", map[string]string{"reason": "no non-thought text and no function call seen across stream"})
		// Feed the semantic-empty EWMA with the observed elapsed time so
		// downstream schedulers can see BOTH the empty-rate and the
		// latency the account cost the client. Requested model
		// (`originalModel`) is the key — 3.6 / 3.1 remain distinct rows
		// from any wire-remapped variant.
		recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), true)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadGateway,
			ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream returned STOP without usable content","status":"UNAVAILABLE"}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
			Kind:                   FailoverKindSemanticEmpty,
			DiagnosticResponseBody: append([]byte(nil), semanticPrecommit.Bytes()...),
		}
	}
	if !headersCommitted && semanticPrecommit.Len() > 0 {
		_, _ = c.Writer.Write(semanticPrecommit.Bytes())
		headersCommitted = true
		semanticPrecommit.Reset()
		if flusher != nil {
			flusher.Flush()
		}
	}
	// Synthetic finishReason terminator. omp / @google/genai treat a
	// stream that ends without a candidates[].finishReason field as
	// truncated and raise "Google API stream ended without a finish
	// reason (connection dropped or response truncated)". Fires when:
	//   - upstream stream ends EOF without a STOP chunk (cloudcode-pa
	//     occasionally truncates under load), OR
	//   - a non-EOF read error aborted the loop above.
	// Either way, write one final synthetic event so the SDK closes.
	if !first && !streamSawFinishReason {
		slog.WarnContext(ctx, "native: stream ended without finishReason — synthesizing OTHER",
			slog.Int64("account_id", accountID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.Bool("saw_text", streamSawText),
			slog.Bool("saw_function_call", streamSawFunctionCall),
		)
		// Lead with a blank line so the synthesized event is always
		// separated from whatever raw bytes preceded it (the upstream
		// stream may have ended mid-line, in which case our `data: {...}`
		// would otherwise concatenate to the previous incomplete event
		// and the SDK parser would treat them as one malformed payload).
		_, _ = c.Writer.Write([]byte("\n\n"))
		_, _ = c.Writer.Write(syntheticFinishReasonSSE("OTHER"))
		if flusher != nil {
			flusher.Flush()
		}
	}
	// Anomaly classification — stream-wide so we don't fire on benign final
	// chunks that only carry a thoughtSignature + finishReason=STOP.
	if streamEmptyArgsFn != "" {
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, true, lastChunkPayload,
			"empty_function_args", map[string]string{"function": streamEmptyArgsFn, "reason": "args missing/empty across stream"})
	} else if !streamSawText && !streamSawFunctionCall && len(lastChunkPayload) > 0 {
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, true, lastChunkPayload,
			"stop_without_content", map[string]string{"reason": "no text and no function call seen across stream"})
	}
	// End-of-stream quality sample. Semantic-empty here is the residual
	// "headers already committed" path: the failover branch at line 1260
	// couldn't fire because bytes went out to the client before we
	// realised the stream carried no usable answer. Recording it keeps
	// the tracker's view of the account honest (client saw an empty
	// response) without a second failover attempt. Requested model is
	// the EWMA key; wire model is metadata only.
	semanticEmpty := isNativeSemanticEmptyCompletion(streamSawText, streamSawFunctionCall, streamFinishReason)
	recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), semanticEmpty)
	slog.DebugContext(ctx, "native.quality.stream_complete",
		slog.Int64("account_id", accountID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.Bool("semantic_empty", semanticEmpty),
		slog.Int64("latency_ms", time.Since(startTime).Milliseconds()))
	return s.finalizeResult(result, startTime), nil
}

// inspectStreamChunk parses a single SSE data payload and reports whether
// it carries text, a function call, and (if it carries a function call)
// whether the args are missing/empty. Returns ("",) when the payload is
// not valid JSON. The empty-args check fires on a per-chunk basis because
// once a function call is emitted streaming concludes immediately — there's
// no "later chunk" to redeem an args={} call.
func isNativeSemanticEmptyCompletion(sawText, sawFunctionCall bool, finishReason string) bool {
	return !sawText && !sawFunctionCall &&
		(finishReason == "" || strings.EqualFold(finishReason, "STOP"))
}

func isNativeSemanticEmptyAnomaly(anomaly string) bool {
	return anomaly == "stop_without_content" || anomaly == "no_candidates"
}

func inspectStreamChunk(payload []byte) (sawText bool, sawFunctionCall bool, emptyArgsFn string) {
	type part struct {
		Text         *string        `json:"text,omitempty"`
		Thought      bool           `json:"thought,omitempty"`
		FunctionCall map[string]any `json:"functionCall,omitempty"`
	}
	type candidate struct {
		Content struct {
			Parts []part `json:"parts"`
		} `json:"content"`
	}
	var env struct {
		Candidates []candidate `json:"candidates"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return false, false, ""
	}
	for _, c := range env.Candidates {
		for _, p := range c.Content.Parts {
			if p.Text != nil && *p.Text != "" && !p.Thought {
				sawText = true
			}
			if p.FunctionCall != nil {
				sawFunctionCall = true
				name, _ := p.FunctionCall["name"].(string)
				args, hasArgs := p.FunctionCall["args"]
				if !hasArgs || args == nil {
					emptyArgsFn = name
					continue
				}
				if m, ok := args.(map[string]any); ok && len(m) == 0 {
					emptyArgsFn = name
				}
			}
		}
	}
	return sawText, sawFunctionCall, emptyArgsFn
}

// extractDataPayload returns the JSON object embedded in an SSE `data:` line,
// or nil if the line is not a data event. The returned slice aliases the
// input — callers MUST copy it before holding past the next loop iteration.
func extractDataPayload(line []byte) []byte {
	trimmed := bytes.TrimSpace(line)
	const prefix = "data:"
	if !bytes.HasPrefix(trimmed, []byte(prefix)) {
		return nil
	}
	payload := bytes.TrimSpace(trimmed[len(prefix):])
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return nil
	}
	return payload
}

// payloadFinishReason returns the first non-empty
// candidates[].finishReason value. Used by streamGeminiToClient both to
// classify semantic-empty STOP responses and to decide whether a synthetic
// terminator is needed.
//
// Malformed JSON and payloads without a finish reason return "". This keeps
// truncated streams eligible for pre-commit failover.
func payloadFinishReason(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}
	var env struct {
		Candidates []struct {
			FinishReason string `json:"finishReason"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return ""
	}
	for _, c := range env.Candidates {
		if finishReason := strings.TrimSpace(c.FinishReason); finishReason != "" {
			return finishReason
		}
	}
	return ""
}

// syntheticFinishReasonSSE returns a fully formed SSE event
//
//	data: {"candidates":[{"finishReason":"<reason>","content":{"role":"model","parts":[{"text":""}]}}]}\n\n
//
// suitable for terminating a stream that the upstream cut short.
// Includes the trailing blank line so the SDK's event parser fires
// the final-event callback immediately.
func syntheticFinishReasonSSE(reason string) []byte {
	if reason == "" {
		reason = "OTHER"
	}
	body := map[string]any{
		"candidates": []any{map[string]any{
			"finishReason": reason,
			"content": map[string]any{
				"role":  "model",
				"parts": []any{map[string]any{"text": ""}},
			},
		}},
	}
	js, err := json.Marshal(body)
	if err != nil {
		// Hand-rolled fallback so the function is unconditionally safe.
		return []byte("data: {\"candidates\":[{\"finishReason\":\"" + reason + "\",\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"\"}]}}]}\n\n")
	}
	out := make([]byte, 0, len(js)+10)
	out = append(out, "data: "...)
	out = append(out, js...)
	out = append(out, '\n', '\n')
	return out
}

func (s *AntigravityNativeGatewayService) passNonStreamingGemini(
	ctx context.Context,
	c *gin.Context,
	accountID int64,
	raw []byte,
	startTime time.Time,
	originalModel, wireModel, action string,
	outboundRequest []byte,
	toolReport toolPrepReport,
) (*ForwardResult, error) {
	// Standard Gemini SDKs read `candidates` / `usageMetadata` at the top
	// level. The agymimic upstream wraps them inside a `response` field;
	// unwrap before forwarding so non-streaming clients also see the
	// canonical shape.
	out := unwrapAgyResponseEnvelopeBody(raw)
	// Back-translate call_mcp_tool function calls if the aggregator was
	// used for this request — keeps omp's tool dispatch transparent.
	out = rewriteAggregatedFunctionCalls(out, toolReport)

	anomaly, details := inspectGeminiResponseForAnomalies(out)
	outcome := anomaly
	switch {
	case len(bytes.TrimSpace(out)) == 0:
		outcome = "empty_body"
	case strings.EqualFold(payloadFinishReason(out), "MALFORMED_FUNCTION_CALL"):
		outcome = "malformed_function_call"
	case isVersionRejectionPayload(out):
		outcome = "version_rejection"
	case outcome == "":
		outcome = "success"
	}
	captureAntigravityAB(ctx, c, diagnosticcapture.Record{
		Route:             "antigravity-native",
		Model:             originalModel,
		WireModel:         wireModel,
		Action:            action,
		Stream:            false,
		AccountID:         accountID,
		Outcome:           outcome,
		OutboundRequest:   outboundRequest,
		UpstreamResponse:  raw,
		ConvertedResponse: out,
	})

	// Defense-in-depth: cloudcode-pa has been observed returning 200 OK
	// with Content-Length: 0 in rare edge cases (e.g. upstream-side
	// transient internal error that doesn't materialise as a 5xx). Without
	// this guard we'd write an empty 200 to the client, and SDKs that
	// expect `{candidates: [...]}` (google.genai, omp's @google/genai)
	// would construct a default-zero response object instead of raising,
	// surfacing as "Gemini returned empty response" downstream. Treat
	// an empty body as an upstream failure and let the failover loop
	// hop to another account.
	if len(bytes.TrimSpace(out)) == 0 {
		slog.WarnContext(ctx, "native: upstream 200 with empty body",
			slog.Int64("account_id", accountID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.Int("raw_bytes", len(raw)),
		)
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, false, raw, "empty_body", map[string]string{
			"raw_bytes": fmt.Sprintf("%d", len(raw)),
		})
		recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), true)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadGateway,
			ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream returned 200 with empty body","status":"UNAVAILABLE"}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: true,
			Kind:                   FailoverKindSemanticEmpty,
		}
	}

	// Match the streaming guard: cloudcode-pa may embed quota exhaustion in
	// an HTTP-200 non-stream body. Surface 429 before any client write so the
	// handler can rotate accounts and update the shared usage cache.
	if isUpstreamRateLimitPayload(out) {
		slog.WarnContext(ctx, "native: rate-limit error inside 200-OK non-stream response",
			slog.Int64("account_id", accountID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel))
		if s.accountRepo != nil {
			if acc, getErr := s.accountRepo.GetByID(ctx, accountID); getErr == nil && acc != nil {
				s.nativeMarkFamilyExhaustedInCache(ctx, acc, originalModel, out)
			}
		}
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusTooManyRequests,
			ResponseBody:           out,
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
		}
	}

	// Some upstream errors arrive as 200 OK with an `error` field or with
	// the rejection text smuggled into candidates[].content.parts[].text.
	// If the body LOOKS LIKE a version-rejection, kick the refresher and
	// return a failover error so the gateway retries on the next account
	// (or on the next request once the manifest refresh lands).
	if isVersionRejectionPayload(out) {
		slog.WarnContext(ctx, "native: version-rejection text in 200 body, forcing fingerprint refresh",
			slog.Int64("account_id", accountID))
		fingerprint.ForceRefresh()
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadRequest,
			ResponseBody:           out,
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    false,
			RetryableOnSameAccount: true,
		}
	}

	if anomaly != "" {
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, false, out, anomaly, details)
	}
	if isNativeSemanticEmptyAnomaly(anomaly) {
		slog.WarnContext(ctx, "native: non-stream response without usable content — failing over",
			slog.Int64("account_id", accountID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.String("failover_kind", FailoverKindSemanticEmpty.String()))
		recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), true)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadGateway,
			ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream returned STOP without usable content","status":"UNAVAILABLE"}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
			Kind:                   FailoverKindSemanticEmpty,
			DiagnosticResponseBody: append([]byte(nil), out...),
		}
	}

	c.Header("Content-Type", "application/json")
	c.Writer.WriteHeader(http.StatusOK)
	_, _ = c.Writer.Write(out)

	result := &ForwardResult{
		Model:         originalModel,
		UpstreamModel: wireModel,
	}
	if u := extractGeminiUsageFromResponse(raw); u != nil {
		result.Usage.InputTokens = u.PromptTokens
		result.Usage.OutputTokens = u.CandidateTokens
		if u.ModelVersion != "" {
			result.UpstreamModel = u.ModelVersion
		}
	}
	// Success sample: usable body reached client without the semantic-
	// empty failover branch firing. Requested model is the EWMA key —
	// wire model (post ResolveWireFromBody) is metadata only, so
	// gemini-3.6-flash and gemini-3.6-flash-high stay distinct rows.
	recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), false)
	slog.DebugContext(ctx, "native.quality.non_stream_complete",
		slog.Int64("account_id", accountID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.Int64("latency_ms", time.Since(startTime).Milliseconds()))
	return s.finalizeResult(result, startTime), nil
}

// flushBufferedNativeResponse writes a buffered non-streaming Gemini
// response to the client. Used by the agy_list_tools loop after it has
// collected the final upstream response (all discovery roundtrips
// resolved). The body has already been unwrap-envelope'd + back-
// translated by the caller — we just need to flush it in the format
// the client requested.
//
// Streaming client (stream=true): emit one SSE event containing the
// full response, then close. Most major SDKs (@google/genai etc.)
// handle single-event streams correctly.
//
// Non-streaming client (stream=false): write the body as a normal JSON
// response.
func (s *AntigravityNativeGatewayService) flushBufferedNativeResponse(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	requestBody []byte,
	body []byte,
	startTime time.Time,
	originalModel, wireModel string,
	toolReport toolPrepReport,
	stream bool,
	agyListToolsIterations int,
) (*ForwardResult, error) {
	accountID := int64(0)
	if account != nil {
		accountID = account.ID
	}
	// Unwrap agymimic's {response: {...}} envelope so client sees canonical Gemini shape.
	out := unwrapAgyResponseEnvelopeBody(body)
	if len(bytes.TrimSpace(out)) == 0 {
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, stream, body, "empty_body", map[string]string{
			"raw_bytes": fmt.Sprintf("%d", len(body)),
		})
		recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), true)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadGateway,
			ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream returned 200 with empty buffered body","status":"UNAVAILABLE"}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: true,
			Kind:                   FailoverKindSemanticEmpty,
		}
	}

	// Same anomaly check + version-rejection guard as passNonStreamingGemini.
	if isVersionRejectionPayload(out) {
		slog.WarnContext(ctx, "native: version-rejection in agy_list_tools final response",
			slog.Int64("account_id", accountID))
		fingerprint.ForceRefresh()
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadRequest,
			ResponseBody:           out,
			ResponseHeaders:        http.Header{},
			PassthroughVerbatim:    false,
			RetryableOnSameAccount: true,
		}
	}

	anomaly, details := inspectGeminiResponseForAnomalies(out)
	if anomaly != "" {
		logNativeRequestAnomaly(ctx, accountID, originalModel, wireModel, stream, out, anomaly, details)
	}
	if isNativeSemanticEmptyAnomaly(anomaly) {
		slog.WarnContext(ctx, "native: buffered response without usable content — failing over",
			slog.Int64("account_id", accountID),
			slog.String("model", originalModel),
			slog.String("wire_model", wireModel),
			slog.Bool("stream", stream),
			slog.String("failover_kind", FailoverKindSemanticEmpty.String()))
		recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), true)
		return nil, &UpstreamFailoverError{
			StatusCode:             http.StatusBadGateway,
			ResponseBody:           []byte(`{"error":{"code":502,"message":"Antigravity native upstream returned STOP without usable content","status":"UNAVAILABLE"}}`),
			ResponseHeaders:        http.Header{"Content-Type": []string{"application/json"}},
			PassthroughVerbatim:    true,
			RetryableOnSameAccount: false,
			Kind:                   FailoverKindSemanticEmpty,
			DiagnosticResponseBody: append([]byte(nil), out...),
		}
	}

	if stream {
		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")
		c.Writer.WriteHeader(http.StatusOK)
		_, _ = c.Writer.Write(agyListToolsSSEEvent(out))
		if flusher, ok := c.Writer.(http.Flusher); ok {
			flusher.Flush()
		}
	} else {
		c.Header("Content-Type", "application/json")
		c.Writer.WriteHeader(http.StatusOK)
		_, _ = c.Writer.Write(out)
	}

	result := &ForwardResult{
		Model:         originalModel,
		UpstreamModel: wireModel,
	}
	if u := extractGeminiUsageFromResponse(body); u != nil {
		result.Usage.InputTokens = u.PromptTokens
		result.Usage.OutputTokens = u.CandidateTokens
		if u.ModelVersion != "" {
			result.UpstreamModel = u.ModelVersion
		}
	}
	s.maybeLogChatHistory(ctx, account, requestBody, body, originalModel, wireModel,
		toolReport.DiscoveryMode, toolReport.AggregatorName, stream, startTime,
		0, agyListToolsIterations, "")
	// Success sample for the agy_list_tools-buffered path. Same rules
	// as the direct-stream/non-stream success recorders: requested model
	// is the EWMA key; wire model rides in slog metadata only.
	recordNativeAccountQuality(ctx, accountID, originalModel, time.Since(startTime), false)
	slog.DebugContext(ctx, "native.quality.buffered_complete",
		slog.Int64("account_id", accountID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.Bool("stream", stream),
		slog.Int("agy_list_tools_iterations", agyListToolsIterations),
		slog.Int64("latency_ms", time.Since(startTime).Milliseconds()))
	return s.finalizeResult(result, startTime), nil
}

// maybeLogChatHistory builds + enqueues a ChatHistoryEntry when logging
// is enabled globally AND for this account. All work is async-safe; on
// failure we drop the entry rather than block the request.
func (s *AntigravityNativeGatewayService) maybeLogChatHistory(
	ctx context.Context,
	account *Account,
	requestBody []byte,
	responseBody []byte,
	originalModel, wireModel, discoveryMode, aggregatorName string,
	stream bool,
	startTime time.Time,
	firstTokenMs int64,
	agyListToolsIterations int,
	errMsg string,
) {
	if s.chatHistoryLog == nil || !s.chatHistoryLog.IsEnabled() {
		return
	}
	if !AccountAllowsChatHistory(account) {
		return
	}
	var reqObj, respObj map[string]any
	if len(requestBody) > 0 {
		_ = json.Unmarshal(requestBody, &reqObj)
	}
	if len(responseBody) > 0 {
		_ = json.Unmarshal(unwrapAgyResponseEnvelopeBody(responseBody), &respObj)
	}
	var accountID int64
	if account != nil {
		accountID = account.ID
	}
	entry := ChatHistoryEntry{
		AccountID:              accountID,
		Platform:               "antigravity_native",
		Model:                  originalModel,
		WireModel:              wireModel,
		Stream:                 stream,
		DiscoveryMode:          discoveryMode,
		AggregatorName:         aggregatorName,
		Request:                reqObj,
		Response:               respObj,
		ToolCallsSeen:          extractToolCallNamesFromResponse(respObj),
		DurationMs:             time.Since(startTime).Milliseconds(),
		FirstTokenMs:           firstTokenMs,
		AgyListToolsIterations: agyListToolsIterations,
		Error:                  errMsg,
	}
	s.chatHistoryLog.Log(entry)
}

func (s *AntigravityNativeGatewayService) finalizeResult(r *ForwardResult, startTime time.Time) *ForwardResult {
	r.Duration = time.Since(startTime)
	return r
}

// ────────────────────────────────────────────────────────────────────────────
// SSE usage extraction
// ────────────────────────────────────────────────────────────────────────────

type geminiUsageView struct {
	PromptTokens    int
	CandidateTokens int
	TotalTokens     int
	ThinkingTokens  int
	ModelVersion    string
}

func extractGeminiUsageFromSSELine(line []byte) *geminiUsageView {
	const prefix = "data:"
	t := bytes.TrimSpace(line)
	if !bytes.HasPrefix(t, []byte(prefix)) {
		return nil
	}
	payload := bytes.TrimSpace(t[len(prefix):])
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return nil
	}
	return extractGeminiUsageFromResponse(payload)
}

func extractGeminiUsageFromResponse(body []byte) *geminiUsageView {
	var env struct {
		Response struct {
			UsageMetadata struct {
				PromptTokenCount     int `json:"promptTokenCount"`
				CandidatesTokenCount int `json:"candidatesTokenCount"`
				TotalTokenCount      int `json:"totalTokenCount"`
				ThoughtsTokenCount   int `json:"thoughtsTokenCount"`
			} `json:"usageMetadata"`
			ModelVersion string `json:"modelVersion"`
		} `json:"response"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil
	}
	if env.Response.UsageMetadata.PromptTokenCount == 0 &&
		env.Response.UsageMetadata.CandidatesTokenCount == 0 {
		return nil
	}
	return &geminiUsageView{
		PromptTokens:    env.Response.UsageMetadata.PromptTokenCount,
		CandidateTokens: env.Response.UsageMetadata.CandidatesTokenCount,
		TotalTokens:     env.Response.UsageMetadata.TotalTokenCount,
		ThinkingTokens:  env.Response.UsageMetadata.ThoughtsTokenCount,
		ModelVersion:    env.Response.ModelVersion,
	}
}

// unwrapAgyResponseEnvelopeBody strips the outer `{"response": {...}}`
// wrapper agymimic / cloudcode-pa returns and emits the inner object as
// canonical Gemini API JSON. Returns the input verbatim when:
//   - it is not valid JSON
//   - the parsed object has no `response` field
//   - the `response` field is not an object
//
// The non-streaming wrapper preserves any extra top-level fields by
// returning the inner object directly (the spec only allows the standard
// candidate / usageMetadata / modelVersion / promptFeedback keys at the
// top of a generateContent response).
func unwrapAgyResponseEnvelopeBody(body []byte) []byte {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return body
	}
	var env struct {
		Response json.RawMessage `json:"response"`
	}
	if err := json.Unmarshal(trimmed, &env); err != nil || len(env.Response) == 0 {
		return body
	}
	// Sanity check: the unwrapped value should also be a JSON object.
	inner := bytes.TrimSpace(env.Response)
	if len(inner) == 0 || inner[0] != '{' {
		return body
	}
	return inner
}

// unwrapAgyResponseEnvelopeLine unwraps a single SSE line of the form
//
//	data: {"response": {...}}
//
// into
//
//	data: {...}
//
// preserving the `data: ` prefix and trailing newline(s). Non-data lines
// (comments, empty keep-alives) are returned verbatim. Lines whose JSON
// payload is not enveloped fall through to the body unwrapper, which
// returns them unchanged.
func unwrapAgyResponseEnvelopeLine(line []byte) []byte {
	const prefix = "data:"
	// Detach trailing CR/LF so we can reattach after rewriting.
	tail := line
	cr := 0
	for len(tail) > 0 && (tail[len(tail)-1] == '\n' || tail[len(tail)-1] == '\r') {
		cr++
		tail = tail[:len(tail)-1]
	}
	if !bytes.HasPrefix(bytes.TrimSpace(tail), []byte(prefix)) {
		return line
	}
	// Find the colon and unwrap the JSON payload.
	idx := bytes.IndexByte(tail, ':')
	if idx < 0 {
		return line
	}
	head := tail[:idx+1]
	payload := tail[idx+1:]
	unwrapped := unwrapAgyResponseEnvelopeBody(bytes.TrimSpace(payload))
	// Preserve the single space after `data:` that real Gemini APIs emit.
	out := make([]byte, 0, len(head)+1+len(unwrapped)+cr)
	out = append(out, head...)
	out = append(out, ' ')
	out = append(out, unwrapped...)
	for i := 0; i < cr; i++ {
		out = append(out, line[len(line)-cr+i])
	}
	return out
}

// ────────────────────────────────────────────────────────────────────────────
// Observability
// ────────────────────────────────────────────────────────────────────────────

// logNativeUpstreamError records a structured warn log for any non-2xx
// response from the daily cloudcode-pa endpoint. The full body and a
// curated header set are captured so admins can correlate per-account
// 429s, schema-related 400s, etc. The body is truncated to 4 KiB to keep
// the docker JSON log driver from blowing up on huge upstream payloads.
func logNativeUpstreamError(
	ctx context.Context,
	accountID int64,
	originalModel, wireModel, action string,
	stream bool,
	status int,
	headers http.Header,
	body []byte,
	outboundEnvelope []byte,
) {
	const maxBody = 4 * 1024
	preview := body
	truncated := false
	if len(preview) > maxBody {
		preview = preview[:maxBody]
		truncated = true
	}
	retryAfter := ""
	wwwAuth := ""
	if headers != nil {
		retryAfter = headers.Get("Retry-After")
		wwwAuth = headers.Get("WWW-Authenticate")
	}
	slog.WarnContext(ctx, "antigravity-native upstream error",
		slog.Int64("account_id", accountID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.String("action", action),
		slog.Bool("stream", stream),
		slog.Int("status", status),
		slog.String("retry_after", retryAfter),
		slog.String("www_authenticate", wwwAuth),
		slog.Bool("body_truncated", truncated),
		slog.String("body", string(preview)),
		slog.Int("outbound_envelope_size", len(outboundEnvelope)),
	)
}

// logNativeRequestAnomaly records a warn log when an HTTP 200 response
// from cloudcode-pa carries semantically broken content — e.g. the model
// emitted a `functionCall` with empty `args`, a STOP without any text or
// function call, or a response with no candidates at all. These don't
// surface as errors (status is 200, body is valid JSON) but client SDKs
// throw schema-validation failures downstream. Logging them inline lets
// us correlate user reports with the exact model + prompt that caused
// the issue.
//
// Pass the inner Gemini response (post-unwrap from the agymimic envelope).
func logNativeRequestAnomaly(
	ctx context.Context,
	accountID int64,
	originalModel, wireModel string,
	stream bool,
	candidatesJSON []byte,
	anomaly string,
	details map[string]string,
) {
	attrs := []any{
		slog.Int64("account_id", accountID),
		slog.String("model", originalModel),
		slog.String("wire_model", wireModel),
		slog.Bool("stream", stream),
		slog.String("anomaly", anomaly),
	}
	for k, v := range details {
		attrs = append(attrs, slog.String(k, v))
	}
	if len(candidatesJSON) > 0 {
		const maxBody = 2 * 1024
		preview := candidatesJSON
		if len(preview) > maxBody {
			preview = preview[:maxBody]
		}
		attrs = append(attrs, slog.String("candidates_preview", string(preview)))
	}
	slog.WarnContext(ctx, "antigravity-native response anomaly", attrs...)
}

// inspectGeminiResponseForAnomalies parses an upstream response body
// (already unwrapped from the agymimic envelope) and returns the first
// anomaly it finds, or "" when the response looks clean. Anomalies:
//
//   - "no_candidates"         — top-level `candidates` is missing/empty
//   - "empty_function_args"   — a `functionCall` part has `args: {}` /
//     missing args; matches the bug pattern that triggered this logging
//   - "stop_without_content"  — finishReason=STOP but no text and no
//     function call (the symptom omp was hitting before the response
//     envelope fix; kept as a guard against regressions)
//
// Returns "" + empty detail map when the response is well-formed.
func inspectGeminiResponseForAnomalies(body []byte) (string, map[string]string) {
	if len(body) == 0 {
		return "no_candidates", nil
	}
	type part struct {
		Text         *string        `json:"text,omitempty"`
		Thought      bool           `json:"thought,omitempty"`
		FunctionCall map[string]any `json:"functionCall,omitempty"`
	}
	type candidate struct {
		Content struct {
			Parts []part `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	}
	var env struct {
		Candidates []candidate `json:"candidates"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return "", nil
	}
	if len(env.Candidates) == 0 {
		return "no_candidates", nil
	}

	var firstEmptyFunction map[string]string
	sawStop := false
	sawMeaningfulTerminal := false
	for _, candidate := range env.Candidates {
		finishReason := strings.TrimSpace(candidate.FinishReason)
		if strings.EqualFold(finishReason, "STOP") {
			sawStop = true
		} else if finishReason != "" {
			sawMeaningfulTerminal = true
		}
		for _, p := range candidate.Content.Parts {
			if p.Text != nil && *p.Text != "" && !p.Thought {
				return "", nil
			}
			if p.FunctionCall == nil {
				continue
			}
			name, _ := p.FunctionCall["name"].(string)
			args, hasArgs := p.FunctionCall["args"]
			if !hasArgs || args == nil {
				if firstEmptyFunction == nil {
					firstEmptyFunction = map[string]string{"function": name, "reason": "args missing"}
				}
				continue
			}
			if m, ok := args.(map[string]any); ok && len(m) == 0 {
				if firstEmptyFunction == nil {
					firstEmptyFunction = map[string]string{"function": name, "reason": "args is empty object"}
				}
				continue
			}
			return "", nil
		}
	}
	if firstEmptyFunction != nil {
		return "empty_function_args", firstEmptyFunction
	}
	if sawMeaningfulTerminal {
		return "", nil
	}
	if sawStop {
		return "stop_without_content", map[string]string{"finish_reason": "STOP"}
	}
	return "no_candidates", nil
}

// ────────────────────────────────────────────────────────────────────────────
// Quota fetch — every request goes through agymimic's api.Client so the
// wire fingerprint, identity, and token refresh match real agy.exe. Mirrors
// the legacy *antigravity.Client.FetchAvailableModels + LoadCodeAssist pair
// but uses agynative.NewAPIClient under the hood.
// ────────────────────────────────────────────────────────────────────────────

// FetchQuota is the native-platform implementation of the dashboard
// USAGE WINDOWS refresh. It first runs the account's agy start-up sequence
// (once per process), then answers from agy's own calls with agy's bodies:
//   - /v1internal:fetchAvailableModels {"project":…} → model list + per-model quota
//   - /v1internal:loadCodeAssist {"metadata":{"ideType":"ANTIGRAVITY"}} → tier + AI Credits
//
// Answers the bootstrap obtained less than a minute ago are reused instead
// of asking again. A fresh fetchAvailableModels answer also refreshes the
// account's catalog. Refreshed tokens are persisted back to the DB.
//
// Returns parsed legacy types so the downstream UsageInfo builder in
// AntigravityQuotaFetcher can stay identical between legacy and native.
func (s *AntigravityNativeGatewayService) FetchQuota(
	ctx context.Context,
	account *Account,
) (*antigravity.FetchAvailableModelsResponse, *antigravity.LoadCodeAssistResponse, error) {
	if account == nil {
		return nil, nil, fmt.Errorf("native quota: nil account")
	}
	if account.Platform != domain.PlatformAntigravityNative {
		return nil, nil, fmt.Errorf("native quota: wrong platform %q", account.Platform)
	}

	cli, proxyURL, err := s.clientFor(ctx, account)
	if err != nil {
		return nil, nil, err
	}
	acct, err := s.agent.prepare(ctx, account, cli, proxyURL)
	if err != nil {
		return nil, nil, err
	}

	// 1) fetchAvailableModels.
	var modelsResp []byte
	if acct.catalog != nil && time.Since(acct.catalog.FetchedAt) < agent.Freshness {
		modelsResp = acct.catalog.Raw
	} else {
		project, _ := json.Marshal(struct {
			Project string `json:"project"`
		}{acct.project})
		modelsResp, err = s.nativeRawJSON(ctx, cli, "/v1internal:fetchAvailableModels", project)
		if err != nil {
			return nil, nil, err
		}
		if cat, storeErr := s.agent.catalogs.Store(acct.key, modelsResp); storeErr == nil {
			s.agent.indexCatalog(acct.key, cat)
		}
	}
	var models antigravity.FetchAvailableModelsResponse
	if err := json.Unmarshal(modelsResp, &models); err != nil {
		return nil, nil, fmt.Errorf("native quota: parse fetchAvailableModels: %w", err)
	}

	// 2) loadCodeAssist. Failure here is non-fatal: tier display and AI
	//    Credits balance go missing but the model list still renders.
	loadRaw := acct.state.FreshLoadCodeAssist()
	if loadRaw == nil {
		loadRaw, err = s.nativeRawJSON(ctx, cli, "/v1internal:loadCodeAssist", []byte(agent.LoadCodeAssistBody))
		if err != nil {
			slog.WarnContext(ctx, "native quota: loadCodeAssist failed (non-fatal)",
				"account_id", account.ID, "error", err)
			s.maybePersistRefreshedTokens(ctx, account, cli)
			return &models, nil, nil
		}
	}
	var load antigravity.LoadCodeAssistResponse
	if err := json.Unmarshal(loadRaw, &load); err != nil {
		slog.WarnContext(ctx, "native quota: parse loadCodeAssist (non-fatal)",
			"account_id", account.ID, "error", err)
		s.maybePersistRefreshedTokens(ctx, account, cli)
		return &models, nil, nil
	}

	s.maybePersistRefreshedTokens(ctx, account, cli)
	return &models, &load, nil
}

// nativeRawJSON wraps cli.RawRequest with the bookkeeping every native
// cloudcode-pa call needs:
//   - drain and close the response body once
//   - decode HTTP 403 into *antigravity.ForbiddenError so the upstream
//     forbidden-classification path in AntigravityQuotaFetcher fires
//   - turn non-200 into the same error shape the legacy client uses
//     ("fetchAvailableModels 失败 (HTTP <n>): <body>") so existing
//     buildAntigravityDegradedUsage heuristics still classify it
func (s *AntigravityNativeGatewayService) nativeRawJSON(
	ctx context.Context,
	cli *api.Client,
	path string,
	body []byte,
) ([]byte, error) {
	resp, err := cli.RawRequest(ctx, path, body)
	if err != nil {
		return nil, fmt.Errorf("native quota: %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()

	// agymimic pins `Accept-Encoding: gzip` on every cloudcode-pa request to
	// match real agy.exe's wire fingerprint. When the client sets that
	// header explicitly, net/http intentionally does NOT auto-decode — the
	// caller is expected to handle Content-Encoding itself.
	//
	// Without this, the response body still has the gzip magic bytes
	// (\x1f\x8b…) and json.Unmarshal blows up with
	// "invalid character '\x1f' looking for beginning of value".
	var bodyReader io.Reader = resp.Body
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gr, gzErr := gzip.NewReader(resp.Body)
		if gzErr != nil {
			return nil, fmt.Errorf("native quota: gzip reader %s: %w", path, gzErr)
		}
		defer func() { _ = gr.Close() }()
		bodyReader = gr
	}
	raw, readErr := io.ReadAll(bodyReader)
	if readErr != nil {
		return nil, fmt.Errorf("native quota: read %s: %w", path, readErr)
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return raw, nil
	case http.StatusForbidden:
		return nil, &antigravity.ForbiddenError{StatusCode: resp.StatusCode, Body: string(raw)}
	default:
		// Keep error string compatible with buildAntigravityDegradedUsage
		// (which checks for "HTTP 401" / "HTTP 429" substrings).
		return nil, fmt.Errorf("fetchAvailableModels 失败 (HTTP %d): %s", resp.StatusCode, string(raw))
	}
}

// maybePersistRefreshedTokens compares the agymimic client's current in-memory
// tokens against the account's stored credentials. If agymimic's
// ensureFresh() refreshed the access_token during this FetchQuota call, the
// new pair is written back to the DB so the next dashboard poll (or the
// background TokenRefreshService) sees the fresh values and doesn't trigger
// a redundant refresh.
//
// Best-effort: a persistence failure is logged but does not affect the
// quota result we return to the caller.
func (s *AntigravityNativeGatewayService) maybePersistRefreshedTokens(
	ctx context.Context,
	account *Account,
	cli *api.Client,
) {
	if cli == nil || account == nil || s.accountRepo == nil {
		return
	}
	fresh := cli.Tokens()
	if fresh.AccessToken == "" {
		return
	}
	stored, _ := account.Credentials["access_token"].(string)
	if fresh.AccessToken == stored {
		return // no refresh happened
	}
	updated := map[string]any{
		"access_token":    fresh.AccessToken,
		"refresh_token":   fresh.RefreshToken,
		"token_type":      "Bearer",
		"email":           fresh.Email,
		"project_id":      fresh.ProjectID,
		"tier_id":         fresh.TierID,
		"installation_id": fresh.InstallationID,
		"instance_label":  fresh.InstanceLabel,
		"connection_id":   fresh.ConnectionID,
	}
	if !fresh.ExpiresAt.IsZero() {
		updated["expires_at"] = fresh.ExpiresAt.Unix()
	}
	merged := MergeCredentials(account.Credentials, updated)
	if err := persistAccountCredentials(ctx, s.accountRepo, account, merged); err != nil {
		slog.WarnContext(ctx, "native quota: persist refreshed tokens failed",
			"account_id", account.ID, "error", err)
		return
	}
	// (cached client still has fresh tokens in memory; persistence above is
	// purely for the next process start / dashboard poll.)
}

// isAntigravityVersionRejection identifies an upstream response that the
// daily-cloudcode-pa endpoint emits when the User-Agent's Antigravity
// version is below the current accepted minimum. Body is the verbatim
// upstream response (truncated by the caller in some paths — we only
// scan the first 4 KiB).
//
// Patterns observed in the wild:
//
//	HTTP 400 FAILED_PRECONDITION
//	  "This version of Antigravity is no longer supported. Please update..."
//	HTTP 426 Upgrade Required
//	  "Antigravity version <X.Y.Z> is no longer supported"
//
// We match case-insensitively on the canonical phrase + a small set of
// equivalent variants Google has used historically. Returns true when
// any pattern is detected.
func isAntigravityVersionRejection(status int, body []byte) bool {
	// Status filter — version errors land on 400 (FAILED_PRECONDITION)
	// or 426 (Upgrade Required). 4xx with the keyword in body, anything
	// other than 5xx, is fair game.
	if status < 400 || status >= 500 {
		return false
	}
	if len(body) == 0 {
		return false
	}
	scan := body
	if len(scan) > 4096 {
		scan = scan[:4096]
	}
	low := bytes.ToLower(scan)
	keywords := [][]byte{
		[]byte("no longer supported"),
		[]byte("please update"),
		[]byte("client version is too old"),
		[]byte("upgrade required"),
		[]byte("antigravity version"),
		[]byte("version of antigravity"),
	}
	hits := 0
	for _, k := range keywords {
		if bytes.Contains(low, k) {
			hits++
			if hits >= 1 && bytes.Contains(low, []byte("antigravity")) {
				return true
			}
		}
	}
	return false
}

// isVersionRejectionPayload scans a 200 OK response body for telltale
// signs that upstream actually rejected the request because the client
// version is too old. cloudcode-pa occasionally returns 200 with the
// error payload either:
//
//   - at top level: `{"error":{"message":"This version of Antigravity is no longer supported"}}`
//   - inside candidates[].content.parts[].text smuggled as model output
//
// We treat either pattern as a hard failure and trigger force-refresh +
// failover so the user doesn't see the rejection text as the model's reply.
func isVersionRejectionPayload(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	scan := body
	if len(scan) > 16*1024 {
		scan = scan[:16*1024]
	}
	low := bytes.ToLower(scan)
	// Must mention antigravity AND a "outdated client" phrase.
	if !bytes.Contains(low, []byte("antigravity")) {
		return false
	}
	patterns := [][]byte{
		[]byte("no longer supported"),
		[]byte("please update"),
		[]byte("client version is too old"),
		[]byte("upgrade required"),
	}
	for _, p := range patterns {
		if bytes.Contains(low, p) {
			return true
		}
	}
	return false
}

// isUpstreamRateLimitPayload returns true when an SSE payload (or any
// upstream body slice) carries a Google `code:429 / RESOURCE_EXHAUSTED /
// QUOTA_EXHAUSTED` error event. Symmetric to isVersionRejectionPayload:
// pre-write inspector for the case where cloudcode-pa returns
// `HTTP 200 OK` but the very first SSE event is actually an error JSON.
// Without this guard the bytes flow straight through `c.Writer.Write`,
// gin commits the 200 OK headers, and the failover loop can no longer
// rotate accounts — the client sees a 200 stream containing a 429
// error and the SDK surfaces it as `RESOURCE_EXHAUSTED`.
//
// HTTP-level 429 (status != 200 from upstream) is handled separately by
// ForwardGemini's `resp.StatusCode != http.StatusOK` branch and is NOT
// the case this helper exists for.
func isUpstreamRateLimitPayload(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	scan := body
	if len(scan) > 8*1024 {
		scan = scan[:8*1024]
	}
	// Must contain an `"error"` envelope AND one of the well-known
	// rate-limit markers. The `"code":429` numeric match is conservative
	// (json formatters preserve compact spacing for numeric fields).
	if !bytes.Contains(scan, []byte(`"error"`)) {
		return false
	}
	for _, p := range [][]byte{
		[]byte(`"code":429`),
		[]byte(`"code": 429`),
		[]byte(`"status":"RESOURCE_EXHAUSTED"`),
		[]byte(`"status": "RESOURCE_EXHAUSTED"`),
		[]byte(`"reason":"QUOTA_EXHAUSTED"`),
		[]byte(`"reason": "QUOTA_EXHAUSTED"`),
	} {
		if bytes.Contains(scan, p) {
			return true
		}
	}
	return false
}

// FetchUpstreamModels returns the served model names this native account's
// fetchAvailableModels catalog offers: each current family that has at least
// one offered tier, followed by those tiers. Used by the admin "Sync upstream
// supported models" button in the account edit modal.
func (s *AntigravityNativeGatewayService) FetchUpstreamModels(ctx context.Context, account *Account) ([]string, error) {
	if account == nil {
		return nil, fmt.Errorf("native fetch models: nil account")
	}
	if account.Platform != domain.PlatformAntigravityNative {
		return nil, fmt.Errorf("native fetch models: wrong platform %q", account.Platform)
	}
	cli, proxyURL, err := s.clientFor(ctx, account)
	if err != nil {
		return nil, fmt.Errorf("native fetch models: client: %w", err)
	}
	acct, err := s.agent.prepare(ctx, account, cli, proxyURL)
	if err != nil {
		return nil, fmt.Errorf("native fetch models: %w", err)
	}
	if acct.catalog == nil {
		return nil, fmt.Errorf("native fetch models: upstream: fetchAvailableModels failed")
	}
	var out []string
	for _, f := range nativeCatalogRoster(acct.catalog) {
		out = append(out, f.ID)
		for _, t := range f.Tiers {
			out = append(out, t.ID)
		}
	}
	return out, nil
}

// ────────────────────────────────────────────────────────────────────────────
// TestConnection — admin "Test Account Connection" probe for native accounts.
// Sends one generation exactly like a client request would go out, so the
// dialog shows actual model output instead of a black box.
// ────────────────────────────────────────────────────────────────────────────

// TestConnection sends a minimal one-off prompt (no system prompt: agy's own
// identity is sent) the way client traffic goes out: the account's bootstrap,
// its catalog's SKU and the agent envelope.
//
// It returns the answer text (.Text, never empty) and the wire model used
// (.MappedModel). Every other outcome is an error worded for the admin
// dialog: the model not offered to the account (catalog miss, upstream 404
// NOT_FOUND or the retired-model notice), any other upstream status, an
// error event, or an answer without text. A 403 asking for verification or
// reporting a TOS violation comes back as a structured result instead.
func (s *AntigravityNativeGatewayService) TestConnection(
	ctx context.Context,
	account *Account,
	modelID string,
	prompt string,
) (*TestConnectionResult, error) {
	if account == nil {
		return nil, fmt.Errorf("native test: nil account")
	}
	if account.Platform != domain.PlatformAntigravityNative {
		return nil, fmt.Errorf("native test: wrong platform %q", account.Platform)
	}

	publicModel := modelID
	if mapped := mapAntigravityModel(account, modelID); mapped != "" {
		publicModel = mapped
	}
	wireModel, served := agynative.ResolveModel(publicModel, "")
	if !served {
		return nil, fmt.Errorf("native test: %s", nativeModelNotServedMessage(modelID))
	}

	cli, proxyURL, err := s.clientFor(ctx, account)
	if err != nil {
		return nil, err
	}
	acct, sku, err := s.prepareNativeGeneration(ctx, account, cli, proxyURL, wireModel, false)
	if err != nil {
		var failover *UpstreamFailoverError
		if errors.As(err, &failover) && failover.Kind == FailoverKindModelUnavailable {
			return nil, nativeTestModelUnavailable(modelID, "its model catalog does not offer "+wireModel, nativeIndexedCatalog(account.ID))
		}
		return nil, err
	}

	userPrompt := strings.TrimSpace(prompt)
	if userPrompt == "" {
		userPrompt = defaultGeminiTextTestPrompt
	}
	innerBody, _ := json.Marshal(map[string]any{
		"contents": []any{map[string]any{
			"role":  "user",
			"parts": []any{map[string]any{"text": userPrompt}},
		}},
	})
	s.armNativeTelemetryUploader(ctx, acct, cli, proxyURL)
	s.nativeTelemetryStartupBatch(acct)
	resp, envelope, tcall, err := s.agent.send(ctx, cli, acct, sku, innerBody, "")
	if err != nil {
		return nil, fmt.Errorf("native test: request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	s.maybePersistRefreshedTokens(ctx, account, cli)

	// Non-200 paths — surface the verification URL on validation_required
	// 403, pause the account, return a structured TestConnectionResult so
	// the admin dialog can render a clickable link.
	if resp.StatusCode != http.StatusOK {
		rawBody, _ := io.ReadAll(resp.Body)
		logNativeUpstreamError(ctx, account.ID, modelID, wireModel, "streamGenerateContent", true, resp.StatusCode, resp.Header, rawBody, envelope)
		upstreamMsg := nativeTestUpstreamDetail(resp.StatusCode, rawBody)
		if resp.StatusCode == http.StatusForbidden {
			fbType := classifyForbiddenType(string(rawBody))
			result := &TestConnectionResult{
				MappedModel:  wireModel,
				ErrorMessage: extractAgyErrorMessage(rawBody),
			}
			if fbType == forbiddenTypeValidation {
				result.NeedsVerify = true
				result.ValidationURL = extractValidationURL(string(rawBody))
				s.pauseAccountForValidation(ctx, account, result.ErrorMessage, rawBody, result.ValidationURL)
				return result, nil
			}
			if fbType == forbiddenTypeViolation {
				result.IsBanned = true
				s.pauseAccountForViolation(ctx, account, result.ErrorMessage, rawBody)
				return result, nil
			}
			return result, nativeTestFail("Upstream returned HTTP 403: %s", upstreamMsg)
		}
		if nativeUpstreamModelNotFound(resp.StatusCode, rawBody) {
			s.modelAvailability.markUnavailable(account.ID, wireModel, time.Now())
			return nil, nativeTestModelUnavailable(modelID, "upstream answered HTTP 404 "+upstreamMsg, nativeIndexedCatalog(account.ID))
		}
		return nil, nativeTestFail("Upstream returned HTTP %d: %s", resp.StatusCode, upstreamMsg)
	}

	rawBody, err := readNativeStream(s.telemetryResponse(resp, tcall))
	if err != nil {
		return nil, nativeTestFail("Reading the upstream stream failed: %v", err)
	}
	if len(bytes.TrimSpace(rawBody)) == 0 {
		return nil, nativeTestFail("Upstream returned HTTP 200 with an empty stream (no events)")
	}
	// An error event that arrived before any candidate.
	if gjson.GetBytes(rawBody, "error").Exists() {
		code := int(gjson.GetBytes(rawBody, "error.code").Int())
		upstreamMsg := nativeTestUpstreamDetail(code, rawBody)
		if nativeUpstreamModelNotFound(code, rawBody) {
			return nil, nativeTestModelUnavailable(modelID, "upstream answered 404 "+upstreamMsg, nativeIndexedCatalog(account.ID))
		}
		return nil, nativeTestFail("Upstream stream returned an error: %s", upstreamMsg)
	}
	var parsed types.Response
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return nil, nativeTestFail("Upstream answer could not be decoded: %v", err)
	}
	text := extractAnswerTextFromAgyResponse(&parsed)
	finishReason := responseFirstFinishReason(&parsed)
	slog.InfoContext(ctx, "native test connection probe",
		"account_id", account.ID,
		"public_model", modelID,
		"wire_model", wireModel,
		"text_len", len(text),
		"candidates", responseCandidateCount(&parsed),
		"finish_reason", finishReason,
		"parts_summary", responsePartsSummary(&parsed),
	)
	if strings.TrimSpace(text) == "" {
		if finishReason == "" {
			finishReason = "none"
		}
		return nil, nativeTestFail("Upstream returned no answer text (HTTP 200, finishReason %s, %s)", finishReason, responsePartsSummary(&parsed))
	}
	if nativeRetiredModelNotice(text) {
		return nil, nativeTestModelUnavailable(modelID, fmt.Sprintf("upstream answered %q", strings.TrimSpace(text)), nativeIndexedCatalog(account.ID))
	}
	return &TestConnectionResult{
		Text:        text,
		MappedModel: wireModel,
	}, nil
}

// nativeTestError is an account-test verdict worded for the admin dialog.
type nativeTestError struct{ msg string }

func (e *nativeTestError) Error() string { return e.msg }

func nativeTestFail(format string, args ...any) error {
	return &nativeTestError{msg: fmt.Sprintf(format, args...)}
}

// nativeTestModelUnavailable is the account test's verdict for a model the
// account does not offer; it lists the families the account's catalog offers
// when the catalog is known.
func nativeTestModelUnavailable(model, reason string, cat *agent.Catalog) error {
	msg := fmt.Sprintf("Model %s is not available on this account: %s", model, strings.TrimSuffix(reason, "."))
	if cat != nil {
		var families []string
		for _, f := range nativeCatalogRoster(cat) {
			families = append(families, f.ID)
		}
		if len(families) == 0 {
			msg += ". This account's model catalog offers none of the served models"
		} else {
			msg += ". Models in this account's catalog: " + strings.Join(families, ", ")
		}
	}
	return &nativeTestError{msg: msg}
}

// nativeTestUpstreamDetail is an upstream error body as one readable line:
// google.rpc status and message when present, else the body's start, else
// the HTTP status text.
func nativeTestUpstreamDetail(status int, raw []byte) string {
	if msg := extractAgyErrorMessage(raw); msg != "" {
		return msg
	}
	if body := strings.TrimSpace(string(raw)); body != "" {
		const limit = 300
		if r := []rune(body); len(r) > limit {
			body = string(r[:limit]) + "…"
		}
		return body
	}
	if text := http.StatusText(status); text != "" {
		return text
	}
	return "empty body"
}

// nativeRetiredModelNotice recognizes upstream's retired-model answer: HTTP
// 200 whose text is "<Model> is no longer available. Please switch to …"
// (see AGENT/agy-gemini-protocol-and-replay-plan.md, rolling retirement).
func nativeRetiredModelNotice(text string) bool {
	return strings.Contains(strings.ToLower(text), " is no longer available")
}

func (s *AntigravityNativeGatewayService) setAccountErrorIfCurrent(ctx context.Context, account *Account, message string) (bool, error) {
	if account == nil || s.accountRepo == nil {
		return false, nil
	}
	if conditional, ok := s.accountRepo.(ConditionalAccountErrorRepository); ok {
		return conditional.SetErrorIfUnchanged(ctx, account.ID, account.UpdatedAt, message)
	}
	if err := s.accountRepo.SetError(ctx, account.ID, message); err != nil {
		return false, err
	}
	return true, nil
}

// pauseAccountForValidation sets the account to error status with a
// human-readable reason that includes the upstream validation URL when
// available. Called from both TestConnection and ForwardGemini's 403
// branch — keeps a single source of truth for "VALIDATION_REQUIRED →
// stop scheduling this account until an operator verifies it in
// Google's signin flow".
func (s *AntigravityNativeGatewayService) pauseAccountForValidation(
	ctx context.Context,
	account *Account,
	upstreamMsg string,
	rawBody []byte,
	validationURL string,
) {
	if account == nil || s.accountRepo == nil {
		return
	}
	msg := "Validation required (403): account needs Google verification"
	if upstreamMsg != "" {
		msg += " | upstream: " + upstreamMsg
	}
	if validationURL != "" {
		msg += " | validation_url: " + validationURL
	}
	updated, err := s.setAccountErrorIfCurrent(ctx, account, msg)
	if err != nil {
		slog.WarnContext(ctx, "native: SetError(validation_required) failed",
			slog.Int64("account_id", account.ID), slog.String("error", err.Error()))
		return
	}
	if !updated {
		slog.InfoContext(ctx, "native: ignored stale validation pause", slog.Int64("account_id", account.ID))
		return
	}
	slog.WarnContext(ctx, "native: account paused — validation required",
		slog.Int64("account_id", account.ID),
		slog.String("upstream_msg", upstreamMsg),
		slog.String("validation_url", validationURL),
		slog.Int("body_bytes", len(rawBody)),
	)
}

// pauseAccountForViolation mirrors pauseAccountForValidation for the
// TOS_VIOLATION 403 case. Same persistence path; different log/key.
func (s *AntigravityNativeGatewayService) pauseAccountForViolation(
	ctx context.Context,
	account *Account,
	upstreamMsg string,
	rawBody []byte,
) {
	if account == nil || s.accountRepo == nil {
		return
	}
	msg := "Account violation (403): terms of service violation"
	if upstreamMsg != "" {
		msg += " | upstream: " + upstreamMsg
	}
	updated, err := s.setAccountErrorIfCurrent(ctx, account, msg)
	if err != nil {
		slog.WarnContext(ctx, "native: SetError(violation) failed",
			slog.Int64("account_id", account.ID), slog.String("error", err.Error()))
		return
	}
	if !updated {
		slog.InfoContext(ctx, "native: ignored stale violation pause", slog.Int64("account_id", account.ID))
		return
	}
	slog.WarnContext(ctx, "native: account paused — TOS violation",
		slog.Int64("account_id", account.ID),
		slog.String("upstream_msg", upstreamMsg),
		slog.Int("body_bytes", len(rawBody)),
	)
}

// pauseAccountForReauth mirrors pauseAccountForValidation/Violation for
// the "account needs re-authentication" case — when the upstream's
// OAuth token has been revoked (invalid_grant on refresh) or the
// upstream returns a "Re-auth Required" error body directly. Same
// persistence path (SetError → account.Status becomes 'error' →
// selector's IsSchedulable returns false → next SelectAccountForModel
// skips it) as the 403 helpers.
//
// Recovery: operator re-runs the OAuth flow via the admin UI (which
// clears the error status). Until then, the account is out of
// rotation, matching the "Re-auth Required" badge shown in USAGE
// WINDOWS.
func (s *AntigravityNativeGatewayService) pauseAccountForReauth(
	ctx context.Context,
	account *Account,
	upstreamMsg string,
	rawBody []byte,
) {
	if account == nil || s.accountRepo == nil {
		return
	}
	msg := "Re-auth required: account OAuth token needs re-authentication"
	if upstreamMsg != "" {
		msg += " | upstream: " + upstreamMsg
	}
	updated, err := s.setAccountErrorIfCurrent(ctx, account, msg)
	if err != nil {
		slog.WarnContext(ctx, "native: SetError(reauth_required) failed",
			slog.Int64("account_id", account.ID), slog.String("error", err.Error()))
		return
	}
	if !updated {
		slog.InfoContext(ctx, "native: ignored stale reauth pause", slog.Int64("account_id", account.ID))
		return
	}
	slog.WarnContext(ctx, "native: account paused — re-auth required",
		slog.Int64("account_id", account.ID),
		slog.String("upstream_msg", upstreamMsg),
		slog.Int("body_bytes", len(rawBody)),
	)
}

// nativeIsReauthRequired reports whether the requested-account's
// USAGE WINDOWS cache flags it as needs_reauth (set by the periodic
// quota fetch on HTTP 401 / invalid_grant). Used by ForwardGemini's
// proactive check to skip accounts the dashboard already shows as
// "Re-auth Required" — the SAME cache the UI reads. Cache-cold
// returns false (never over-block).
func (s *AntigravityNativeGatewayService) nativeIsReauthRequired(accountID int64) bool {
	if s.usageCache == nil {
		return false
	}
	raw, ok := s.usageCache.antigravityCache.Load(accountID)
	if !ok {
		return false
	}
	entry, ok := raw.(*antigravityUsageCache)
	if !ok || entry == nil || entry.usageInfo == nil {
		return false
	}
	return entry.usageInfo.NeedsReauth
}

// nativeBodyIndicatesReauth reports whether an upstream error body
// carries the "Re-auth" / re-authentication signal (case-insensitive).
// Cloudcode-pa surfaces this in several shapes:
//   - HTTP 400 with error.message containing "Re-auth" or "reauth"
//   - HTTP 401 UNAUTHENTICATED with a message about token refresh
//   - agymimic-wrapped errors surfacing "invalid_grant" in the body
//
// Any hit → the caller should call pauseAccountForReauth so the
// selector skips this account until an operator re-runs the OAuth
// flow.
func nativeBodyIndicatesReauth(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	low := strings.ToLower(string(body))
	return strings.Contains(low, "re-auth") ||
		strings.Contains(low, "reauth") ||
		strings.Contains(low, "invalid_grant") ||
		strings.Contains(low, "re-authentication")
}

// extractAgyErrorMessage parses the upstream JSON body for
// `error.message`. Returns "" when the body doesn't parse or the field
// is missing — caller should fall back to the raw bytes.
func extractAgyErrorMessage(rawBody []byte) string {
	if len(rawBody) == 0 {
		return ""
	}
	var env struct {
		Error struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rawBody, &env); err != nil {
		return ""
	}
	if env.Error.Message == "" {
		return env.Error.Status
	}
	if env.Error.Status != "" {
		return env.Error.Status + ": " + env.Error.Message
	}
	return env.Error.Message
}

// extractAnswerTextFromAgyResponse returns the concatenated answer text of
// the first candidate; thought parts are not an answer and are left out.
func extractAnswerTextFromAgyResponse(resp *types.Response) string {
	if resp == nil || len(resp.Response.Candidates) == 0 {
		return ""
	}
	var text strings.Builder
	for _, p := range resp.Response.Candidates[0].Content.Parts {
		if p.Thought || p.Text == "" {
			continue
		}
		_, _ = text.WriteString(p.Text)
	}
	return text.String()
}

// responseCandidateCount returns len(candidates) for log diagnostics.
func responseCandidateCount(resp *types.Response) int {
	if resp == nil {
		return 0
	}
	return len(resp.Response.Candidates)
}

// responseFirstFinishReason returns Candidates[0].FinishReason ("" if
// no candidates). Surfaces MAX_TOKENS / SAFETY / OTHER for diagnostics.
func responseFirstFinishReason(resp *types.Response) string {
	if resp == nil || len(resp.Response.Candidates) == 0 {
		return ""
	}
	return resp.Response.Candidates[0].FinishReason
}

// responsePartsSummary returns a compact "n=text,thought,fn,inline,empty"
// breakdown of Candidates[0].Content.Parts for log diagnostics.
func responsePartsSummary(resp *types.Response) string {
	if resp == nil || len(resp.Response.Candidates) == 0 {
		return "no_candidates"
	}
	var text, thought, fn, inline, empty int
	for _, p := range resp.Response.Candidates[0].Content.Parts {
		switch {
		case p.Thought && p.Text != "":
			thought++
		case p.Text != "":
			text++
		case p.FunctionCall != nil:
			fn++
		case p.InlineData != nil:
			inline++
		default:
			empty++
		}
	}
	return fmt.Sprintf("text=%d thought=%d fn=%d inline=%d empty=%d",
		text, thought, fn, inline, empty)
}

// nativeFamilyForModel classifies a native antigravity model into
// one of the two upstream quota families that agy.exe's own UI
// exposes: "gemini" (all gemini-* models including image variants)
// or "others" (claude-*, gpt-*, anything else). Empty string when
// the input is empty.
//
// Same classification logic drives both:
//   - proactive check: nativeIsFamilyExhausted reads the USAGE WINDOWS
//     cache and returns true if ANY family-mate is at 100 %
//   - reactive cache update: on 429, we mark the failing model at
//     100 % in the same cache so the next proactive check catches it
//     without needing to write anything to account.Extra
func nativeFamilyForModel(model string) string {
	m := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(model, "models/")))
	if m == "" {
		return ""
	}
	if strings.HasPrefix(m, "gemini-") {
		return "gemini"
	}
	return "others"
}

// nativeIsClaudeModel reports whether the wire model is one of the Claude
// models Antigravity serves through the same cloudcode-pa endpoint. Verified
// against real agy.exe 1.1.24/1.1.25 `models` output on 2026-09-02:
// claude-sonnet-4-6 and claude-opus-4-6-thinking.
func nativeIsClaudeModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(model, "models/")))
	return strings.HasPrefix(m, "claude-")
}

// nativeSkipsToolInjection reports whether sub2api's Gemini-only tool
// aggregation layer must be bypassed for this wire model. Real agy.exe sends
// non-Gemini models (Claude, GPT-OSS) requests whose tool declarations are
// exactly the caller's own, with no call_mcp_tool aggregator, no
// agy_list_tools discovery declaration and no injected MCP catalog text.
func nativeSkipsToolInjection(model string) bool {
	return nativeFamilyForModel(model) != "gemini"
}

// nativeModelInFamily reports whether the given upstream model name
// (as it appears in cache keys — normalized/lowercased) belongs to
// the given family. Used by nativeIsFamilyExhausted's aggregation.
func nativeModelInFamily(model, family string) bool {
	m := strings.ToLower(model)
	switch family {
	case "gemini":
		return strings.HasPrefix(m, "gemini-")
	case "others":
		return !strings.HasPrefix(m, "gemini-")
	}
	return false
}

// nativeIsFamilyExhausted reads the USAGE WINDOWS in-memory cache
// (populated by AccountUsageService.getAntigravityUsage on every
// dashboard render + by nativeMarkFamilyExhaustedInCache on every
// 429) and returns true if ANY member of the requested family shows
// utilization >= 100 with the upstream-reported reset time still in
// the future.
//
// Cache-cold (no cache entry yet) returns false — never over-block
// scheduling. The reactive 429 path warms the cache on first
// upstream error, so subsequent selections converge.
func (s *AntigravityNativeGatewayService) nativeIsFamilyExhausted(accountID int64, requestedModel string) bool {
	if s.usageCache == nil {
		return false
	}
	fam := nativeFamilyForModel(requestedModel)
	if fam == "" {
		return false
	}
	raw, ok := s.usageCache.antigravityCache.Load(accountID)
	if !ok {
		return false
	}
	entry, ok := raw.(*antigravityUsageCache)
	if !ok || entry == nil || entry.usageInfo == nil {
		return false
	}
	quota := entry.usageInfo.AntigravityQuota
	if len(quota) == 0 {
		return false
	}
	now := time.Now()
	for modelName, q := range quota {
		if q == nil || q.Utilization < 100 {
			continue
		}
		if !nativeModelInFamily(modelName, fam) {
			continue
		}
		// Reset already passed → stale entry, don't over-block.
		if q.ResetTime != "" {
			if reset, err := time.Parse(time.RFC3339, q.ResetTime); err == nil && !now.Before(reset) {
				continue
			}
		}
		return true
	}
	return false
}

// nativeMarkFamilyExhaustedInCache updates the USAGE WINDOWS cache
// so the failing model shows 100 % utilization with the parsed
// reset time. That's the same cache the dashboard renders and the
// selector's proactive check reads — one source of truth, no writes
// to account.Extra or model_rate_limits.
//
// Reset priority: ParseGeminiRateLimitResetTime (structured
// retryDelay + quotaResetDelay + "Please retry in Xs" +
// "Resets in Xh Ym Zs") → ApplyCustom429Policy per-account cooldown
// → antigravityDefaultRateLimitDuration (30 s). Mirrors gemini's
// handleGeminiUpstreamError order exactly.
func (s *AntigravityNativeGatewayService) nativeMarkFamilyExhaustedInCache(
	ctx context.Context,
	account *Account,
	originalModel string,
	body []byte,
) time.Time {
	if s.usageCache == nil || account == nil {
		return time.Time{}
	}
	modelKey := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(originalModel, "models/")))
	if modelKey == "" {
		return time.Time{}
	}

	var resetAt time.Time
	if ts := ParseGeminiRateLimitResetTime(body); ts != nil {
		resetAt = time.Unix(*ts, 0)
	} else if cd, used, _ := ApplyCustom429Policy(account); used {
		resetAt = time.Now().Add(cd)
	} else {
		resetAt = time.Now().Add(antigravityDefaultRateLimitDuration)
	}

	// 1) Update the USAGE WINDOWS in-memory cache so dashboard renders
	//    the exhaustion (family bar goes red) — same cache the proactive
	//    check reads.
	s.usageCacheMu.Lock()
	raw, _ := s.usageCache.antigravityCache.Load(account.ID)
	entry, _ := raw.(*antigravityUsageCache)
	now := time.Now()
	usageInfo := &UsageInfo{UpdatedAt: &now}
	timestamp := now
	if entry != nil {
		timestamp = entry.timestamp
		if entry.usageInfo != nil {
			copied := *entry.usageInfo
			usageInfo = &copied
		}
	}
	quota := make(map[string]*AntigravityModelQuota, len(usageInfo.AntigravityQuota)+1)
	for name, modelQuota := range usageInfo.AntigravityQuota {
		quota[name] = modelQuota
	}
	quota[modelKey] = &AntigravityModelQuota{
		Utilization: 100,
		ResetTime:   resetAt.UTC().Format(time.RFC3339),
	}
	usageInfo.AntigravityQuota = quota
	updated := &antigravityUsageCache{usageInfo: usageInfo, timestamp: timestamp}
	updated.timestamp = now
	s.usageCache.antigravityCache.Store(account.ID, updated)
	s.usageCacheMu.Unlock()

	// 2) Mark the account rate-limited at the DB level so
	//    Account.IsSchedulable() naturally skips it on the NEXT select.
	//    Mirrors what GeminiMessagesCompatService.handleGeminiUpstreamError
	//    does — this is the standard sub2api pattern for "429 → skip
	//    account until reset". No STATUS badges (this only touches
	//    account.RateLimitedAt / RateLimitResetAt, not model_rate_limits).
	if s.accountRepo != nil {
		if err := s.accountRepo.SetRateLimited(ctx, account.ID, resetAt); err != nil {
			slog.WarnContext(ctx, "native: SetRateLimited failed",
				slog.Int64("account_id", account.ID),
				slog.String("error", err.Error()))
		}
	}

	slog.InfoContext(ctx, "native: 429 → cache marked + SetRateLimited",
		slog.Int64("account_id", account.ID),
		slog.String("model", modelKey),
		slog.String("family", nativeFamilyForModel(modelKey)),
		slog.Time("reset_at", resetAt),
		slog.Duration("cooldown", time.Until(resetAt).Truncate(time.Second)))
	return resetAt
}

// nativeFamilyResetForModel returns the earliest future reset_time
// across every exhausted (utilization >= 100) family-mate of the
// requested model in the USAGE WINDOWS cache. Used by the proactive
// check to feed a SetRateLimited call so the selector's next pass
// skips the account naturally. Returns zero time when nothing usable
// is found — caller must guard.
func (s *AntigravityNativeGatewayService) nativeFamilyResetForModel(accountID int64, requestedModel string) time.Time {
	if s.usageCache == nil {
		return time.Time{}
	}
	fam := nativeFamilyForModel(requestedModel)
	if fam == "" {
		return time.Time{}
	}
	raw, ok := s.usageCache.antigravityCache.Load(accountID)
	if !ok {
		return time.Time{}
	}
	entry, ok := raw.(*antigravityUsageCache)
	if !ok || entry == nil || entry.usageInfo == nil {
		return time.Time{}
	}
	now := time.Now()
	var best time.Time
	for modelName, q := range entry.usageInfo.AntigravityQuota {
		if q == nil || q.Utilization < 100 {
			continue
		}
		if !nativeModelInFamily(modelName, fam) {
			continue
		}
		if q.ResetTime == "" {
			continue
		}
		reset, err := time.Parse(time.RFC3339, q.ResetTime)
		if err != nil || !now.Before(reset) {
			continue
		}
		if best.IsZero() || reset.Before(best) {
			best = reset
		}
	}
	return best
}
