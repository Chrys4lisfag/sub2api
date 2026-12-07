package service

// Clearcut telemetry of antigravity_native: the play.googleapis.com/log
// traffic real agy.exe sends alongside its generations, ported from the
// agynative relay (third_party/agymimic/agent/telemetry) and wired to the
// gateway's own account model.
//
//   - One process-wide telemetry.Manager (lazily built), one Uploader per
//     account key — the SAME key the bootstrap uses (nativeAgentKey: account
//     id + proxy/refresh-token/email fingerprint) — and one Emitter per
//     conversation trajectory. A restart fires the start-up batch once per
//     account, not per request.
//   - The play POST is authorized with the account's own access token and
//     leaves through the account's own HTTP client (its proxy), so the
//     telemetry egress matches the account's cloudcode-pa egress. The
//     uploader is re-armed on every generation, so a token refresh
//     mid-conversation reaches the next play POST.
//   - Telemetry never fails or delays a generation: emission only enqueues
//     on a background worker (Uploader), and every entry point here is
//     nil-safe when the kill switch is off.
//   - Kill switch: ANTIGRAVITY_NATIVE_TELEMETRY=off (also 0/false/OFF)
//     disables the whole subsystem with zero behavior change. Default on.
//
// The observer sits at the single point every served generation passes
// through: the upstream v1internal SSE stream. telemetryStreamReader wraps
// resp.Body before any protocol translation consumes it — the Gemini
// streaming path (streamGeminiToClient), the Gemini non-streaming
// aggregation (readNativeStream) and the Anthropic route (the shared Claude
// processors) all read the same stream through it, so both client protocols
// and both stream modes are covered by one observer.
//
// Conversation ids are the ones the agent envelope just sent (agent.Session
// from BuildEnvelope), so every server-cross-checkable field — sessionId,
// trajectory_id, execution_id, responseId, token counts — matches what
// upstream sees. That is the entire point of the simulation: a client that
// generates but never logs leaves every responseId orphaned server-side.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/proxyutil"
	"github.com/koval/agymimic/agent"
	"github.com/koval/agymimic/agent/telemetry"
	"github.com/koval/agymimic/api"
	"github.com/koval/agymimic/fingerprint"
	"github.com/koval/agymimic/transport"
)

// telemetryTokenTimeout bounds the access-token lookup for arming a play
// uploader; it must stay well under a generation's latency budget (and a
// failure is dropped silently, never propagated).
const telemetryTokenTimeout = 10 * time.Second

// playEndpoint is where real agy.exe posts its Clearcut batches.
const playEndpoint = "https://play.googleapis.com/log"

var (
	nativeTelemetryOnce sync.Once
	nativeTelemetry     *telemetry.Manager
)

// nativeTelemetryManager lazily builds the process-wide Manager and installs
// the identity + play transport the way the relay's main does. The identity
// (ide_version / os / arch) is also re-installed after every advertised
// bump by fingerprint's identity updater (telemetry.SetVersion there), so a
// mid-run bump reaches new events. Nil-safe: every caller checks Off().
func nativeTelemetryManager() *telemetry.Manager {
	nativeTelemetryOnce.Do(func() {
		telemetry.SetVersion(fingerprint.AdvertisedVersion())
		if osType, arch := fingerprint.AdvertisedPlatform(); osType != "" {
			telemetry.SetPlatform(osType, arch)
		}
		telemetry.SetHomeDir(telemetryHomeDir())

		play := transport.NewPlay()
		// Like the cloudcode client, honor the standard proxy env vars for
		// the play endpoint; per-account proxies are armed per Uploader.
		play.Proxy = http.ProxyFromEnvironment
		telemetry.SetPlayTransport(play)

		cacheDir := filepath.Join(os.TempDir(), "sub2api-agy-telemetry")
		nativeTelemetry = telemetry.NewManager(playEndpoint, cacheDir, true, func(f string, a ...any) {
			slog.Warn("native telemetry: " + fmt.Sprintf(f, a...))
		})
	})
	return nativeTelemetry
}

// telemetryHomeDir is the user home the config snapshot paths use.
func telemetryHomeDir() string {
	if h, err := os.UserHomeDir(); err == nil {
		return h
	}
	return ""
}

// ShutdownNativeTelemetry final-flushes every account's uploader (window
// is_final=true) within a bounded timeout. The server's shutdown path calls
// it; safe to call multiple times and when telemetry never built.
func ShutdownNativeTelemetry(timeout time.Duration) {
	if nativeTelemetry != nil {
		nativeTelemetry.Shutdown(timeout)
	}
}

// nativeTelemetryPlayClient returns the HTTP client a freshly-armed play
// uploader uses: the account's PROXY on the pinned play transport (h2
// hello), so telemetry leaves through the account's egress but with the
// wire shape real agy uses for play.googleapis.com — not the cloudcode
// transport. Nil (no proxy: the account goes direct) falls back to the
// shared play client. Swappable so tests can redirect the play egress.
var nativeTelemetryPlayClient = func(cli *api.Client, proxyURL string) *http.Client {
	u, err := url.Parse(strings.TrimSpace(proxyURL))
	if err != nil || u == nil || u.Scheme == "" {
		return nil // direct egress: shared pinned play client
	}
	// Apply the account's proxy to the play transport the same way the
	// generation transport gets it: http(s) sets Proxy, socks5/socks5h set
	// DialContext. Detecting the proxy on the client's transport misses the
	// socks case entirely (its Proxy stays nil), leaving telemetry on the
	// server's own egress while generations leave through the proxy.
	play := transport.NewPlay()
	if err := proxyutil.ConfigureTransportProxy(play, u); err != nil {
		return nil // bad proxy: fall back to the shared play client
	}
	return &http.Client{Transport: play}
}

// armNativeTelemetryUploader arms the account's uploader with its CURRENT
// access token and its own HTTP client, creating the uploader on first use.
// Called on every generation (cheap after the first: one map hit), so a
// token refresh mid-conversation re-arms the next play POST.
func (s *AntigravityNativeGatewayService) armNativeTelemetryUploader(ctx context.Context, acct *nativeAccount, cli *api.Client, proxyURL string) {
	m := nativeTelemetryManager()
	if m == nil || m.Off() || acct == nil || cli == nil {
		return
	}
	up := m.Account(acct.key)
	if up == nil {
		return
	}
	up.SetHTTPClient(nativeTelemetryPlayClient(cli, proxyURL))
	tctx, cancel := context.WithTimeout(ctx, telemetryTokenTimeout)
	defer cancel()
	tok, err := cli.AccessToken(tctx)
	if err != nil || tok == "" {
		// Keep the previous token armed; the play POST then either
		// succeeds with it or fails softly. Never propagate.
		return
	}
	up.SetToken(tok)
}

// nativeTelemetryStartupBatch emits the analytics batch a real CLI session
// sends after its stores load: once per account per process, at bootstrap
// completion. The tier/region are the account's own loadCodeAssist /
// fetchUserInfo answers ("" until observed, like the real CLI's first batch).
func (s *AntigravityNativeGatewayService) nativeTelemetryStartupBatch(acct *nativeAccount) {
	m := nativeTelemetryManager()
	if m == nil || m.Off() || acct == nil || acct.state == nil {
		return
	}
	acct.state.StartupOnce().Do(func() {
		cfg := m.BaseConfigFor(acct.key)
		cfg.UserTier, cfg.Region = acct.state.TierRegion()
		if em := m.EmitterFor(acct.key, "startup-"+acct.key); em != nil {
			em.StartupBatch(&cfg)
		}
	})
}

// nativeTelemetryCall is one in-flight observed generation. A nil value
// means telemetry is off; every helper below is nil-safe.
type nativeTelemetryCall struct {
	em   *telemetry.Emitter
	call *telemetry.Call
	cfg  *telemetry.Config
}

// beginNativeTelemetryTurn starts the per-generation observation right
// before the envelope leaves, with the SAME conversation ids the envelope
// carries. sess.NewPrompt marks a fresh user turn (a tool-result
// continuation is not one).
func (s *AntigravityNativeGatewayService) beginNativeTelemetryTurn(acct *nativeAccount, sku *agent.SKU, sess agent.Session) *nativeTelemetryCall {
	m := nativeTelemetryManager()
	if m == nil || m.Off() || acct == nil || sku == nil || acct.state == nil {
		return nil
	}
	em := m.EmitterFor(acct.key, sess.TrajectoryID)
	if em == nil {
		return nil
	}
	cfg := m.BaseConfigFor(acct.key)
	cfg.TrajectoryID = sess.TrajectoryID
	cfg.CascadeID = sess.AgentID
	cfg.ExecutionID = sess.ExecutionID
	cfg.SessionID = sess.SessionID
	cfg.Model = sku.ID
	cfg.ModelFamily = sku.ID
	cfg.ModelLabel = sku.DisplayName
	cfg.MaxOutputTokens = sku.MaxOutputTokens
	cfg.ThinkingLevel = sku.ThinkingLevel
	cfg.UserTier, cfg.Region = acct.state.TierRegion()
	call := em.BeginTurn(&cfg, agent.Identity, int64(sess.Step), sess.NewPrompt)
	return &nativeTelemetryCall{em: em, call: call, cfg: &cfg}
}

// completeNativeTelemetry records the observed stream facts and emits the
// step event (upstream responseId + usage + timings), the generator
// snapshot, the hook chain and — when the answer carried no tool call — the
// execution-end events (stop chain + execution metadata). hasToolCall
// continues the conversation, exactly as the relay does.
func (s *AntigravityNativeGatewayService) completeNativeTelemetry(tc *nativeTelemetryCall, obs *nativeTelemetryStreamFacts) {
	if tc == nil {
		return
	}
	usage := telemetry.Usage{
		FullPromptTokens: obs.prompt,
		Candidates:       obs.candidates,
		Thoughts:         obs.thoughts,
		Cached:           obs.cached,
		PromptTokens:     obs.prompt,
	}
	if obs.cached > 0 {
		usage.PromptTokens = obs.prompt - obs.cached
	}
	tc.em.Observe(tc.call, obs.responseID, usage, obs.toolCalls)
	hasToolCall := len(obs.toolCalls) > 0
	tc.em.CompleteCall(tc.call, hasToolCall, hasToolCall)
	if !hasToolCall {
		tc.em.EndExecution(tc.cfg)
	}
}

// nativeTelemetryStreamFacts is what the observer pulled out of the
// proxied SSE: the upstream responseId, usageMetadata and the function
// calls — the fields Google can cross-check against the generate stream.
type nativeTelemetryStreamFacts struct {
	responseID string
	prompt     int64
	candidates int64
	thoughts   int64
	cached     int64
	toolCalls  []telemetry.ToolCall
	sawContent bool
}

// observeLine parses one raw SSE line of the v1internal stream (envelope
// intact: `data: {"response": {...}}`) and records the telemetry facts.
// Mirrors the relay's streamObserver.
func (o *nativeTelemetryStreamFacts) observeLine(line []byte) {
	payload, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return
	}
	var ev struct {
		Response struct {
			Candidates []struct {
				Content struct {
					Parts []struct {
						Text         string           `json:"text"`
						FunctionCall *json.RawMessage `json:"functionCall"`
					} `json:"parts"`
				} `json:"content"`
			} `json:"candidates"`
			UsageMetadata *struct {
				PromptTokenCount        int64 `json:"promptTokenCount"`
				CandidatesTokenCount    int64 `json:"candidatesTokenCount"`
				ThoughtsTokenCount      int64 `json:"thoughtsTokenCount"`
				CachedContentTokenCount int64 `json:"cachedContentTokenCount"`
			} `json:"usageMetadata"`
			ResponseID string `json:"responseId"`
		} `json:"response"`
	}
	if json.Unmarshal(bytes.TrimSpace(payload), &ev) != nil {
		return
	}
	if ev.Response.ResponseID != "" {
		o.responseID = ev.Response.ResponseID
	}
	if ev.Response.UsageMetadata != nil {
		o.prompt = ev.Response.UsageMetadata.PromptTokenCount
		o.candidates = ev.Response.UsageMetadata.CandidatesTokenCount
		o.thoughts = ev.Response.UsageMetadata.ThoughtsTokenCount
		o.cached = ev.Response.UsageMetadata.CachedContentTokenCount
	}
	for _, cand := range ev.Response.Candidates {
		for _, part := range cand.Content.Parts {
			if part.Text != "" || part.FunctionCall != nil {
				o.sawContent = true
			}
			if part.FunctionCall != nil {
				var fc struct {
					ID   string          `json:"id"`
					Name string          `json:"name"`
					Args json.RawMessage `json:"args"`
				}
				if json.Unmarshal(*part.FunctionCall, &fc) == nil {
					o.toolCalls = append(o.toolCalls, telemetry.ToolCall{ID: fc.ID, Name: fc.Name, Args: string(fc.Args)})
				}
			}
		}
	}
}

// telemetryStreamReader wraps the upstream SSE body so every byte the
// protocol translators consume also feeds the telemetry observer: responseId,
// usageMetadata, function calls and the first-content (ttft) moment. It
// passes bytes through untouched — zero change to what clients receive —
// and completes the observation once at stream end.
type telemetryStreamReader struct {
	inner io.Reader
	svc   *AntigravityNativeGatewayService
	tc    *nativeTelemetryCall
	facts nativeTelemetryStreamFacts
	first bool   // ttft not yet sent
	done  bool   // observation completed
	buf   []byte // partial-line tail
}

// newTelemetryStreamReader wraps body for the call tc. A nil tc (telemetry
// off) returns body unchanged, so the read path is never touched.
func (s *AntigravityNativeGatewayService) newTelemetryStreamReader(body io.Reader, tc *nativeTelemetryCall) io.Reader {
	if tc == nil {
		return body
	}
	return &telemetryStreamReader{inner: body, svc: s, tc: tc}
}

// telemetryResponse returns resp with its body wrapped for the telemetry
// observer when tc is non-nil (telemetry on); resp unchanged otherwise, so
// the read path is never touched.
func (s *AntigravityNativeGatewayService) telemetryResponse(resp *http.Response, tc *nativeTelemetryCall) *http.Response {
	if tc == nil || resp == nil {
		return resp
	}
	out := *resp
	out.Body = io.NopCloser(s.newTelemetryStreamReader(resp.Body, tc))
	return &out
}

// Read passes bytes through, observing every complete SSE line. The ttft
// event fires at the first content line; the step/generator/hook burst at
// stream end (EOF or a read error, whichever comes first, exactly once).
func (r *telemetryStreamReader) Read(p []byte) (int, error) {
	n, err := r.inner.Read(p)
	if n > 0 {
		r.observe(p[:n])
	}
	if err != nil && !r.finish() {
		return n, err
	}
	return n, err
}

// observe scans the freshly read bytes line by line, keeping a partial tail.
func (r *telemetryStreamReader) observe(chunk []byte) {
	r.buf = append(r.buf, chunk...)
	for {
		idx := bytes.IndexByte(r.buf, '\n')
		if idx < 0 {
			break
		}
		line := r.buf[:idx]
		rest := r.buf[idx+1:]
		r.buf = append([]byte(nil), rest...) // copy: observeLine must not retain r.buf
		r.facts.observeLine(line)
		if !r.first && r.facts.sawContent {
			r.first = true
			r.tc.em.FirstContent(r.tc.call)
		}
	}
}

// finish completes the observation once; false when it already ran.
func (r *telemetryStreamReader) finish() bool {
	if r.done || r.tc == nil {
		return false
	}
	r.done = true
	// A trailing partial line (stream cut without a newline) still counts.
	if len(r.buf) > 0 {
		r.facts.observeLine(r.buf)
	}
	// The generation finished: emit the step event whose responseId,
	// sessionId and token counts are what this stream really carried.
	r.svc.completeNativeTelemetry(r.tc, &r.facts)
	return true
}
