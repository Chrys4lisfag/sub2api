package service

// The agent wire of antigravity_native: what real agy.exe 1.5.25 sends, as the
// agynative relay v0.2.3 reproduces it (ported to third_party/agymimic/agent).
//
//   - Once per gateway process and account, before that account's first
//     generation: agy's start-up call sequence, through the account's own HTTP
//     client (proxy + agy transport). Its fetchAvailableModels answer is the
//     account's catalog (refetched after 10 minutes, as the relay does).
//   - Every generation is one `requestType: agent` envelope sent to
//     v1internal:streamGenerateContent?alt=sse, preceded once per new
//     trajectory by writeTrajectoryAcls.
//   - Conversation state (agent id, trajectory id, sessionId, step, request
//     index, execution ids) lives per account and conversation; a request that
//     fails over to another account uses that account's own state.
//
// State is keyed by an account key that changes when the account's proxy,
// refresh token or email change, which resets its bootstrap, catalog and
// conversations. Access-token rotation does not.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/tidwall/gjson"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
	"github.com/koval/agymimic/agent"
	"github.com/koval/agymimic/api"
	"github.com/koval/agymimic/fingerprint"
)

// nativeStreamPath is the only generation call agy sends.
const nativeStreamPath = "/v1internal:streamGenerateContent?alt=sse"

// nativeCatalogIndex holds each native account's current fetchAvailableModels
// catalog (accountID -> *agent.Catalog) for scheduling-time exclusion.
var nativeCatalogIndex sync.Map

// nativeAgent is the agent-wire state of one gateway process.
type nativeAgent struct {
	catalogs *agent.Catalogs
	accounts *agent.Accounts
	sessions *agent.Sessions
	keys     sync.Map // accountID -> current account key
	rotateMu sync.Mutex
	// beginTelemetry starts the telemetry observation of one generation,
	// with the ids the envelope just sent. Nil when telemetry is off. It
	// returns per-request state the CALLER owns; nothing is stored here —
	// concurrent generations must never share telemetry state.
	beginTelemetry func(acct *nativeAccount, sku *agent.SKU, sess agent.Session) *nativeTelemetryCall
}

func newNativeAgent() *nativeAgent {
	a := &nativeAgent{catalogs: agent.NewCatalogs(), sessions: agent.NewSessions()}
	a.accounts = agent.NewAccounts(a.catalogs, noteNativeVersionRejection, func(format string, args ...any) {
		slog.Warn("native agent: " + fmt.Sprintf(format, args...))
	}, a.indexCatalog)
	a.beginTelemetry = func(acct *nativeAccount, sku *agent.SKU, sess agent.Session) *nativeTelemetryCall {
		return nil // replaced by the gateway service once telemetry is armed
	}
	return a
}

// noteNativeVersionRejection asks for an identity check when an upstream
// answer rejects the advertised agy version.
func noteNativeVersionRejection(body []byte) {
	if bytes.Contains(bytes.ToLower(body), []byte("no longer supported")) {
		fingerprint.ForceRefresh()
	}
}

// nativeAgentKey names the account's agent state. It changes when the proxy,
// refresh token or email change, not when the access token rotates.
func nativeAgentKey(account *Account, proxyURL string) string {
	refresh, _ := account.Credentials["refresh_token"].(string)
	email, _ := account.Credentials["email"].(string)
	sum := sha256.Sum256([]byte(proxyURL + "\x00" + refresh + "\x00" + strings.ToLower(strings.TrimSpace(email))))
	return strconv.FormatInt(account.ID, 10) + ":" + hex.EncodeToString(sum[:8])
}

func accountIDOfKey(key string) (int64, bool) {
	id, _, ok := strings.Cut(key, ":")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(id, 10, 64)
	return n, err == nil
}

// rotate makes key the account's current key, dropping the state of the
// previous one.
func (a *nativeAgent) rotate(accountID int64, key string) {
	if cur, ok := a.keys.Load(accountID); ok && cur.(string) == key {
		return
	}
	a.rotateMu.Lock()
	defer a.rotateMu.Unlock()
	if cur, ok := a.keys.Load(accountID); ok {
		if cur.(string) == key {
			return
		}
		a.dropKey(accountID, cur.(string))
	}
	a.keys.Store(accountID, key)
}

func (a *nativeAgent) dropKey(accountID int64, key string) {
	a.accounts.Reset(key)
	a.catalogs.Drop(key)
	a.sessions.DropPrefix(key + "\x00")
	nativeCatalogIndex.Delete(accountID)
}

// reset forgets everything the agent holds for the account.
func (a *nativeAgent) reset(accountID int64) {
	a.rotateMu.Lock()
	defer a.rotateMu.Unlock()
	if cur, ok := a.keys.LoadAndDelete(accountID); ok {
		a.dropKey(accountID, cur.(string))
	}
	nativeCatalogIndex.Delete(accountID)
}

// indexCatalog publishes a catalog for scheduling when it belongs to the
// account's current key.
func (a *nativeAgent) indexCatalog(key string, cat *agent.Catalog) {
	id, ok := accountIDOfKey(key)
	if !ok || cat == nil {
		return
	}
	if cur, ok := a.keys.Load(id); ok && cur.(string) == key {
		nativeCatalogIndex.Store(id, cat)
	}
}

// nativeAccount is one account prepared for a generation.
type nativeAccount struct {
	key     string
	caller  agent.Caller
	state   *agent.AccountState
	project string
	catalog *agent.Catalog // nil while the account's catalog is unknown
}

// prepare bootstraps the account on first use and returns it with its
// project and catalog. Generation waits for the bootstrap; a failed
// bootstrap or catalog fetch never fails the request (the static roster
// stands in for an unknown catalog). It returns ctx's error when the caller
// went away while waiting.
// nativeDiscoveryFallbackProject is the project agymimic's OAuth discovery
// stores when loadCodeAssist names none; it is no account's project.
const nativeDiscoveryFallbackProject = "rising-fact-p41fc"

// nativeEnvelopeProject is the project generations go out with: the one the
// bootstrap loadCodeAssist named, as agy does; when it named none, the
// project stored at onboarding (managed accounts), else agy's consumer project.
func nativeEnvelopeProject(state *agent.AccountState, account *Account) string {
	if named := state.Named(); named != "" {
		return named
	}
	if stored := strings.TrimSpace(account.GetCredential("project_id")); stored != "" && stored != nativeDiscoveryFallbackProject {
		return stored
	}
	return agent.ConsumerProject
}

func (a *nativeAgent) prepare(ctx context.Context, account *Account, cli *api.Client, proxyURL string) (*nativeAccount, error) {
	key := nativeAgentKey(account, proxyURL)
	a.rotate(account.ID, key)
	acct := &nativeAccount{
		key: key,
		caller: agent.Caller{
			Name:  "account " + strconv.FormatInt(account.ID, 10),
			HTTP:  cli.HTTPClient(),
			Token: cli.AccessToken,
		},
	}
	acct.state = a.accounts.Ensure(key, acct.caller)
	if !agent.WaitFor(ctx, acct.state.Done()) {
		return nil, ctx.Err()
	}
	acct.project = nativeEnvelopeProject(acct.state, account)
	cat, err := a.catalogs.Get(ctx, key, func(ctx context.Context) ([]byte, error) {
		return a.fetchModels(ctx, acct)
	})
	if err == nil {
		acct.catalog = cat
		a.indexCatalog(key, cat)
	} else if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return acct, nil
}

// fetchModels sends agy's fetchAvailableModels for the account.
func (a *nativeAgent) fetchModels(ctx context.Context, acct *nativeAccount) ([]byte, error) {
	token, err := acct.caller.Token(ctx)
	if err != nil {
		return nil, err
	}
	project, _ := json.Marshal(struct {
		Project string `json:"project"`
	}{acct.project})
	r := agent.Post(ctx, acct.caller.HTTP, token, "/v1internal:fetchAvailableModels", project)
	if r.Err != nil {
		return nil, r.Err
	}
	if r.Status != http.StatusOK {
		noteNativeVersionRejection(r.Body)
		return nil, fmt.Errorf("fetchAvailableModels: HTTP %d", r.Status)
	}
	return r.Body, nil
}

// nativeSKU is the SKU sent for wire: the account catalog's when known
// (offered=false when the catalog lacks it), else the static roster's.
func nativeSKU(cat *agent.Catalog, wire string) (sku *agent.SKU, offered bool) {
	if cat != nil {
		if s := cat.Offers(wire); s != nil {
			return s, true
		}
		return nil, false
	}
	_, t, ok := agynative.LookupTier(wire)
	if !ok {
		return nil, false
	}
	return &agent.SKU{
		ID: t.ID, DisplayName: t.DisplayName, ModelEnum: t.ModelEnum,
		MaxOutputTokens: t.MaxOutputTokens, ThinkingLevel: t.ThinkingLevel,
	}, true
}

// nativeCatalogServes reports whether a catalog lets the account serve model:
// an exact wire model must be offered; a family name needs one offered tier.
// Names outside the native roster are left to the mapping checks.
func nativeCatalogServes(cat *agent.Catalog, model string) bool {
	if cat == nil {
		return true
	}
	if f, ok := agynative.LookupFamily(model); ok {
		for _, t := range f.Tiers {
			if cat.Offers(t.ID) != nil {
				return true
			}
		}
		return false
	}
	if _, t, ok := agynative.LookupTier(model); ok {
		return cat.Offers(t.ID) != nil
	}
	return true
}

// nativeAccountMayServe is the scheduling-time availability check of a native
// account: false once its loaded catalog shows it cannot serve the requested
// model. Accounts whose catalog is not loaded yet are left to the per-account
// 404 memory at dispatch.
func nativeAccountMayServe(account *Account, requestedModel string) bool {
	if account == nil || account.Platform != PlatformAntigravityNative || strings.TrimSpace(requestedModel) == "" {
		return true
	}
	raw, ok := nativeCatalogIndex.Load(account.ID)
	if !ok {
		return true
	}
	model := mapAntigravityModel(account, requestedModel)
	if model == "" {
		return true
	}
	return nativeCatalogServes(raw.(*agent.Catalog), model)
}

// nativeIndexedCatalog is the account's loaded catalog, nil while unknown.
func nativeIndexedCatalog(accountID int64) *agent.Catalog {
	raw, ok := nativeCatalogIndex.Load(accountID)
	if !ok {
		return nil
	}
	return raw.(*agent.Catalog)
}

// nativeCatalogRoster is the served roster as a catalog offers it: each
// family with at least one offered tier, holding only those tiers.
func nativeCatalogRoster(cat *agent.Catalog) []agynative.Family {
	var out []agynative.Family
	for _, f := range agynative.Families() {
		var tiers []agynative.Tier
		for _, t := range f.Tiers {
			if cat.Offers(t.ID) != nil {
				tiers = append(tiers, t)
			}
		}
		if len(tiers) > 0 {
			f.Tiers = tiers
			out = append(out, f)
		}
	}
	return out
}

// NativeAccountModels lists the models of a native account for the admin
// model pickers, in the Anthropic /v1/models shape: the served roster the
// account's loaded catalog offers, or the whole roster while its catalog is
// unknown (not loaded since the gateway started). No upstream call is made.
func NativeAccountModels(accountID int64) []antigravity.ClaudeModel {
	all := agynative.ClaudeModels()
	cat := nativeIndexedCatalog(accountID)
	if cat == nil {
		return all
	}
	offered := map[string]bool{}
	for _, f := range nativeCatalogRoster(cat) {
		offered[f.ID] = true
		for _, t := range f.Tiers {
			offered[t.ID] = true
		}
	}
	out := make([]antigravity.ClaudeModel, 0, len(offered))
	for _, m := range all {
		if offered[m.ID] {
			out = append(out, m)
		}
	}
	return out
}

// NativeForwardOption tunes one native forward.
type NativeForwardOption func(*nativeForwardOptions)

type nativeForwardOptions struct {
	conversationScope string
	conversationKey   string
}

// WithNativeConversation names the conversation a request continues: scope
// separates clients (the API key), clientKey is a session identifier the
// client supplied ("" when none); within both, the conversation's first user
// text tells conversations apart.
func WithNativeConversation(scope, clientKey string) NativeForwardOption {
	return func(o *nativeForwardOptions) {
		o.conversationScope = scope
		o.conversationKey = clientKey
	}
}

func applyNativeForwardOptions(opts []NativeForwardOption) nativeForwardOptions {
	var o nativeForwardOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// conversationKey names the conversation state of one account: the client's
// session identifier (when given) plus a hash of the conversation's first
// user text as the client sent it, before the system-prompt move. Follow-up
// turns repeat that text and stay on one trajectory; independent one-shot
// requests under one constant session identifier get their own. With neither
// the request is a one-off.
func (acct *nativeAccount) conversationKey(scope, clientKey string, contents json.RawMessage) string {
	key := acct.key + "\x00" + scope
	clientKey = strings.TrimSpace(clientKey)
	if clientKey != "" {
		key += "\x00s:" + clientKey
	}
	text := agent.FirstUserText(contents)
	if text == "" {
		if clientKey == "" {
			return ""
		}
		return key
	}
	sum := sha256.Sum256([]byte(text))
	return key + "\x01" + hex.EncodeToString(sum[:])
}

// nativeRequestError is a client request the agent envelope cannot carry.
type nativeRequestError struct{ err error }

func (e *nativeRequestError) Error() string { return "invalid request: " + e.err.Error() }

// send builds the agent envelope for a Gemini-shaped body, sends the
// trajectory's ACL once and opens the upstream stream. It returns the
// envelope sent (for diagnostics) and the telemetry observation started
// for this attempt (nil when telemetry is off), so the caller can wrap the
// response body with it. A body that already is a v1internal envelope is
// passed through unchanged apart from a retry's model; it never starts a
// telemetry turn (its conversation ids are the client's, not ours).
func (a *nativeAgent) send(ctx context.Context, cli *api.Client, acct *nativeAccount, sku *agent.SKU, body []byte, convKey string) (*http.Response, []byte, *nativeTelemetryCall, error) {
	var payload []byte
	var tc *nativeTelemetryCall
	if isPrebuiltNativeEnvelope(body) {
		// Passed through as before the agent wire: only the leading unsigned
		// function call of each model turn gets the skip sentinel.
		signed, _ := EnsureGeminiNativeFunctionCallSignatures(body)
		var err error
		if payload, err = syncPrebuiltNativeEnvelope(signed, sku.ID); err != nil {
			return nil, nil, nil, &nativeRequestError{err}
		}
	} else {
		req, err := agent.ParseRequest(body)
		if err != nil {
			return nil, nil, nil, &nativeRequestError{err}
		}
		var sess agent.Session
		if payload, sess, err = agent.BuildEnvelope(acct.project, sku, req, a.sessions, convKey); err != nil {
			return nil, nil, nil, &nativeRequestError{err}
		}
		a.accounts.WriteTrajectoryAcls(ctx, acct.caller, sess)
		// Telemetry begins with the ids the envelope just sent — the whole
		// point of the simulation — so it must start here, before the
		// request leaves. beginTelemetry is nil when telemetry is off; each
		// send owns its call, so concurrent generations never share state.
		if a.beginTelemetry != nil {
			tc = a.beginTelemetry(acct, sku, sess)
		}
	}
	resp, err := cli.RawRequest(ctx, nativeStreamPath, payload)
	return resp, payload, tc, err
}

// conversationKeyFor is conversationKey for a Gemini-shaped body.
func (acct *nativeAccount) conversationKeyFor(opts nativeForwardOptions, body []byte) string {
	clientKey := opts.conversationKey
	if id := gjson.GetBytes(body, "sessionId"); id.Exists() && strings.TrimSpace(id.String()) != "" {
		clientKey = id.String()
	}
	return acct.conversationKey(opts.conversationScope, clientKey, json.RawMessage(gjson.GetBytes(body, "contents").Raw))
}

// nativeGeminiBodyEffort reads the thinking level a Gemini-shaped body asks
// for, as an effort ("" when none): REST, SDK `config` and v1internal shapes,
// camel or snake case.
func nativeGeminiBodyEffort(body []byte) string {
	for _, base := range []string{"generationConfig", "config", "request.generationConfig", "request.config"} {
		for _, key := range []string{"thinkingLevel", "thinking_level"} {
			if v := gjson.GetBytes(body, base+".thinkingConfig."+key); v.Exists() {
				return agent.LevelEffort(json.RawMessage(v.Raw))
			}
		}
	}
	return ""
}

// aggregateNativeStream reads agy's SSE stream whole and returns it as one
// non-streaming v1internal answer, {"response": {...}}: the candidate's parts
// in order (adjacent plain text of the same kind merged), the last finish
// reason, usage and model version. An error event with no candidate before it
// is returned as is, so the usual error checks see it. A stream without any
// event yields an empty body.
func aggregateNativeStream(r io.Reader) ([]byte, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 64<<20)
	var merged map[string]any
	var candidate map[string]any
	var parts []any
	var errorEvent []byte
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		payload, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok {
			continue
		}
		payload = bytes.TrimSpace(payload)
		if len(payload) == 0 || string(payload) == "[DONE]" {
			continue
		}
		var event map[string]any
		dec := json.NewDecoder(bytes.NewReader(payload))
		dec.UseNumber()
		if dec.Decode(&event) != nil {
			continue
		}
		response, _ := event["response"].(map[string]any)
		if response == nil {
			if _, isErr := event["error"]; isErr && merged == nil {
				errorEvent = append([]byte(nil), payload...)
				continue
			}
			if _, hasCandidates := event["candidates"]; !hasCandidates {
				continue
			}
			response = event
		}
		if merged == nil {
			merged = map[string]any{}
		}
		for k, v := range response {
			if k != "candidates" {
				merged[k] = v
			}
		}
		candidates, _ := response["candidates"].([]any)
		if len(candidates) == 0 {
			continue
		}
		cand, _ := candidates[0].(map[string]any)
		if candidate == nil {
			candidate = map[string]any{}
		}
		for k, v := range cand {
			if k != "content" {
				candidate[k] = v
			}
		}
		content, _ := cand["content"].(map[string]any)
		chunkParts, _ := content["parts"].([]any)
		for _, p := range chunkParts {
			parts = appendMergedPart(parts, p)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if merged == nil {
		return errorEvent, nil
	}
	if candidate != nil {
		candidate["content"] = map[string]any{"role": "model", "parts": parts}
		merged["candidates"] = []any{candidate}
	}
	return json.Marshal(map[string]any{"response": merged})
}

// appendMergedPart appends p, joining it to the previous part when both are
// plain text of the same kind (thought or answer) and the previous one is not
// closed by a signature yet.
func appendMergedPart(parts []any, p any) []any {
	cur, ok := p.(map[string]any)
	if !ok || len(parts) == 0 {
		return append(parts, p)
	}
	prev, ok := parts[len(parts)-1].(map[string]any)
	if !ok || !isPlainTextPart(prev) || !isPlainTextPart(cur) || prev["thoughtSignature"] != nil {
		return append(parts, p)
	}
	prevThought, _ := prev["thought"].(bool)
	curThought, _ := cur["thought"].(bool)
	if prevThought != curThought {
		return append(parts, p)
	}
	prevText, _ := prev["text"].(string)
	curText, _ := cur["text"].(string)
	prev["text"] = prevText + curText
	if sig, ok := cur["thoughtSignature"]; ok {
		prev["thoughtSignature"] = sig
	}
	return parts
}

func isPlainTextPart(p map[string]any) bool {
	if _, ok := p["text"].(string); !ok {
		return false
	}
	for k := range p {
		switch k {
		case "text", "thought", "thoughtSignature":
		default:
			return false
		}
	}
	return true
}

// readNativeStream aggregates an upstream stream for a non-streaming caller.
func readNativeStream(resp *http.Response) ([]byte, error) {
	raw, err := aggregateNativeStream(resp.Body)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return raw, nil
}
