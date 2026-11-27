package antigravity

import (
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// AntigravityWireModel resolves public Antigravity model IDs to the backend
// model keys currently accepted by Google's Antigravity generation endpoint.
//
// The public model IDs (gemini-3.5-flash, gemini-3.5-flash-high,
// gemini-3.5-flash-medium) are the names users + the model picker see. The
// wire model names (gemini-3-flash-agent, gemini-3.5-flash-low,
// gemini-3-flash) are what Google's cloudcode-pa backend currently accepts.
// Google may collapse these aliases server-side later, but for now the
// public→wire mapping is mandatory: sending the public name returns 400.
//
// Mirrors router-for-me/CLIProxyAPI PR #3490 (Nov 2026) ::
// internal/misc/antigravity_version.go::AntigravityWireModel.
//
// Anything not in the table is passed through unchanged so the existing
// Claude / Gemini 3 Pro / Gemini 3.1 flows keep working.
func AntigravityWireModel(modelName string) string {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(modelName, "models/")))
	switch normalized {
	// Gemini 3.8 Flash variants (exact identity wire IDs). Verified against
	// real agy.exe 1.1.24 (sha256 7585871b...c95) `models` output and
	// hash-bound stream captures on 2026-09-02.
	case "gemini-3.8-flash-high",
		"gemini-3.8-flash-medium",
		"gemini-3.8-flash-low":
		return normalized
	case "gemini-3.8-flash":
		// Virtual public picker alias. Real AGY never exposes a suffixless
		// 3.8 ID; ResolveWireFromBody consults thinkingLevel, and body-less
		// callers fall back to the real medium tier.
		return "gemini-3.8-flash-medium"
	// Gemini 3.7 Flash variants (exact identity wire IDs)
	case "gemini-3.7-flash-high",
		"gemini-3.7-flash-medium",
		"gemini-3.7-flash-low":
		return normalized
	case "gemini-3.7-flash":
		// Virtual public picker alias. Normal request routing consults
		// thinkingLevel through ResolveWireFromBody; body-less callers use
		// the real medium tier.
		return "gemini-3.7-flash-medium"
	// Gemini 3.6 Flash variants (rolled onto daily-cloudcode-pa 2026-07,
	// not yet in prod cloudcode-pa as of 2026-07-21). Sub2api's native
	// gateway defaults to the DAILY endpoint via agymimic
	// (internal.EndpointDailySandbox), so 3.6 users hit it directly.
	//
	// Wire names match public IDs verbatim — no "extra-low"-style rename
	// trap like 3.5 flash. Verified via /v1internal:fetchAvailableModels
	// (2026-07-21): displayName tier labels ("High"/"Medium"/"Low")
	// align 1:1 with the wire suffix, and thinkingBudget values
	// (10000/4000/1000) match the tier semantics we already trust for
	// 3-flash-agent/3.5-flash-low/3.5-flash-extra-low respectively.
	case "gemini-3.6-flash-high",
		"gemini-3.6-flash-medium",
		"gemini-3.6-flash-low",
		"gemini-3.6-flash-tiered":
		return normalized
	case "gemini-3.6-flash":
		// Suffixless picker → wire "-medium" (mirrors 3.5 flash base
		// → -low default). Body thinkingLevel can still re-route via
		// ResolveWireFromBody.
		return "gemini-3.6-flash-medium"
	// Gemini 3.5 Flash variants
	case "gemini-3.5-flash-high":
		return "gemini-3-flash-agent"
	case "gemini-3.5-flash", "gemini-3.5-flash-medium":
		return "gemini-3.5-flash-low"
	case "gemini-3.5-flash-low":
		// Public "Low" must map to wire "extra-low" — passthrough would
		// silently serve the MEDIUM tier per the daily-cloudcode-pa
		// fetchAvailableModels probe. Real agy.exe sends extra-low.
		return "gemini-3.5-flash-extra-low"
	// Gemini 3 Flash legacy variants (kept for back-compat)
	case "gemini-3-flash-high", "gemini-3-flash-medium", "gemini-3-flash-low":
		return "gemini-3-flash"
	// Gemini 3.1 Pro variants
	case "gemini-3.1-pro-high":
		// Public "3.1 Pro High" → wire alias "gemini-pro-agent" which the
		// daily endpoint accepts without a thinking-budget mandate.
		// Sending the literal public name returns 400 INVALID_ARGUMENT.
		// Real agy's model picker uses gemini-pro-agent for "Gemini 3.1
		// Pro (High)" — verified via probe of /v1internal:fetchAvailableModels.
		return "gemini-pro-agent"
	// Gemini 3 Pro variants are NOT remapped — Google deprecated them on
	// daily-cloudcode-pa (the backend returns "Gemini 3 Pro is no longer
	// available. Please switch to Gemini 3.1 Pro"). They were removed from
	// DefaultModels so admins can't pick them; if a legacy config still
	// sends one, we let it pass through to surface the upstream error
	// rather than silently rewriting to a different tier.
	default:
		// Level-tier virtual aliases (gemini-4-neon, claude-opus-5-5, …)
		// do not exist upstream; body-less callers get the medium tier.
		if IsLevelTierVirtualAlias(normalized) {
			return ResolveLevelTierAlias(normalized, "")
		}
		return modelName
	}
}

// ResolveWireFromBody returns the wire model name, taking the caller's
// explicit `thinkingConfig.thinkingLevel` into account when the public
// name is the suffix-less Gemini 3.5 Flash base.
//
// This lets an upstream client expose a single model entry
// (`gemini-3.5-flash`) and pick the real backend tier via the slider:
//
//	body.thinkingLevel == "high"          → wire gemini-3-flash-agent       (high)
//	body.thinkingLevel ∈ {medium,""}      → wire gemini-3.5-flash-low       (mid)
//	body.thinkingLevel ∈ {low, minimal}   → wire gemini-3.5-flash-extra-low (low)
//
// Suffixed variants (-high / -medium / -low) keep the existing
// AntigravityWireModel behavior — the suffix wins, body thinkingLevel
// does not re-route the wire. This preserves the explicit-tier contract
// for clients that pin a specific variant.
//
// body may be the bare Gemini request (pre-v1internal wrap, key path
// `generationConfig.thinkingConfig.thinkingLevel`) or the wrapped form
// (`request.generationConfig...`); both are checked.
func ResolveWireFromBody(publicName string, body []byte) string {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(publicName, "models/")))
	switch normalized {
	case "gemini-3.8-flash":
		// Virtual picker alias only. The suffixless name is never sent to
		// AGY: its low/medium/high slider selects one exact real wire ID.
		if len(body) == 0 || !gjson.ValidBytes(body) {
			return "gemini-3.8-flash-medium"
		}
		switch extractThinkingLevel(body) {
		case "high":
			return "gemini-3.8-flash-high"
		case "minimal", "low":
			return "gemini-3.8-flash-low"
		case "medium", "":
			return "gemini-3.8-flash-medium"
		default:
			return "gemini-3.8-flash-medium"
		}
	case "gemini-3.7-flash":
		// Virtual picker alias only. The suffixless name is never sent to
		// AGY: its low/medium/high slider selects one exact real wire ID.
		if len(body) == 0 || !gjson.ValidBytes(body) {
			return "gemini-3.7-flash-medium"
		}
		switch extractThinkingLevel(body) {
		case "high":
			return "gemini-3.7-flash-high"
		case "minimal", "low":
			return "gemini-3.7-flash-low"
		case "medium", "":
			return "gemini-3.7-flash-medium"
		default:
			return "gemini-3.7-flash-medium"
		}
	case "gemini-3.5-flash":
		if len(body) == 0 || !gjson.ValidBytes(body) {
			return AntigravityWireModel(publicName)
		}
		switch extractThinkingLevel(body) {
		case "high":
			return "gemini-3-flash-agent"
		case "minimal", "low":
			return "gemini-3.5-flash-extra-low"
		case "medium", "":
			return "gemini-3.5-flash-low"
		default:
			return AntigravityWireModel(publicName)
		}
	case "gemini-3.6-flash":
		// 3.6 Flash slider — wire names are identity (no low↔extra-low
		// rename trap like 3.5). Body's thinkingConfig.thinkingLevel
		// picks the wire tier:
		//
		//   slider=low / minimal → wire gemini-3.6-flash-low     (tb=1000)
		//   slider=medium / ""   → wire gemini-3.6-flash-medium  (tb=4000)
		//   slider=high          → wire gemini-3.6-flash-high    (tb=10000)
		//
		// No body / no level: default to -medium (mirrors the flat
		// AntigravityWireModel fallback for suffixless base ID).
		if len(body) == 0 || !gjson.ValidBytes(body) {
			return "gemini-3.6-flash-medium"
		}
		switch extractThinkingLevel(body) {
		case "high":
			return "gemini-3.6-flash-high"
		case "minimal", "low":
			return "gemini-3.6-flash-low"
		case "medium", "":
			return "gemini-3.6-flash-medium"
		default:
			return AntigravityWireModel(publicName)
		}
	case "gemini-3.1-pro":
		// Pro tier only ships two flavors on agy: low + agent (high).
		// Mirror Flash's slider-driven dispatch so omp can ship a single
		// `gemini-3.1-pro` picker entry and the body's
		// thinkingConfig.thinkingLevel picks the wire variant.
		//
		//   slider=low    → wire gemini-3.1-pro-low  (passthrough)
		//   slider=med    → wire gemini-pro-agent    (no separate medium
		//                                             tier exists; round up
		//                                             to high)
		//   slider=high   → wire gemini-pro-agent    (3.1 Pro High)
		//
		// No body / no level: default to High (matches agy's IDE default
		// for the Pro picker).
		if len(body) == 0 || !gjson.ValidBytes(body) {
			return "gemini-pro-agent"
		}
		switch extractThinkingLevel(body) {
		case "minimal", "low":
			return "gemini-3.1-pro-low"
		case "medium", "high", "":
			return "gemini-pro-agent"
		default:
			return AntigravityWireModel(publicName)
		}
	default:
		// Level-tier virtual aliases: the caller's effort level selects one
		// exact tier ID (see level_tier.go for the captured contract).
		if IsLevelTierVirtualAlias(normalized) {
			if len(body) == 0 || !gjson.ValidBytes(body) {
				return ResolveLevelTierAlias(normalized, "")
			}
			return ResolveLevelTierAlias(normalized, extractThinkingLevel(body))
		}
		return AntigravityWireModel(publicName)
	}
}

// ResolveSemanticRetryModel lowers explicit Antigravity tier aliases to match
// the thinkingLevel selected for a semantic-empty retry. Normal routing keeps
// explicit suffixes authoritative; retry routing must override them because the
// handler intentionally lowers the tier after repeated unusable outputs.
func ResolveSemanticRetryModel(publicName string, body []byte) string {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(publicName, "models/")))
	level := extractThinkingLevel(body)
	switch normalized {
	case "gemini-3.8-flash-high":
		switch level {
		case "medium":
			return "gemini-3.8-flash-medium"
		case "minimal", "low":
			return "gemini-3.8-flash-low"
		}
	case "gemini-3.8-flash-medium":
		if level == "minimal" || level == "low" {
			return "gemini-3.8-flash-low"
		}
	case "gemini-3.7-flash-high":
		switch level {
		case "medium":
			return "gemini-3.7-flash-medium"
		case "minimal", "low":
			return "gemini-3.7-flash-low"
		}
	case "gemini-3.7-flash-medium":
		if level == "minimal" || level == "low" {
			return "gemini-3.7-flash-low"
		}
	case "gemini-3.6-flash-high":
		switch level {
		case "medium":
			return "gemini-3.6-flash-medium"
		case "minimal", "low":
			return "gemini-3.6-flash-low"
		}
	case "gemini-3.6-flash-medium":
		if level == "minimal" || level == "low" {
			return "gemini-3.6-flash-low"
		}
	case "gemini-3.5-flash-high", "gemini-3-flash-agent":
		switch level {
		case "medium":
			return "gemini-3.5-flash-medium"
		case "minimal", "low":
			return "gemini-3.5-flash-low"
		}
	case "gemini-3.5-flash-medium":
		if level == "minimal" || level == "low" {
			return "gemini-3.5-flash-low"
		}
	case "gemini-3.1-pro-high", "gemini-pro-agent":
		if level == "minimal" || level == "low" {
			return "gemini-3.1-pro-low"
		}
	}
	return publicName
}

// extractThinkingLevel returns the first non-empty thinkingLevel found in a
// native Gemini REST body, an OMP @google/genai SDK body, or a wrapped
// v1internal request, normalized to lowercase.
func extractThinkingLevel(body []byte) string {
	keys := []string{
		"generationConfig.thinkingConfig.thinkingLevel",
		"generationConfig.thinkingConfig.thinking_level",
		"config.thinkingConfig.thinkingLevel",
		"config.thinkingConfig.thinking_level",
		"request.generationConfig.thinkingConfig.thinkingLevel",
		"request.generationConfig.thinkingConfig.thinking_level",
		"request.config.thinkingConfig.thinkingLevel",
		"request.config.thinkingConfig.thinking_level",
	}
	for _, k := range keys {
		if v := strings.ToLower(strings.TrimSpace(gjson.GetBytes(body, k).String())); v != "" {
			return v
		}
	}
	return ""
}

// DefaultVariantThinkingLevel returns the implied thinking effort level for
// public Gemini 3.5/3.6 Flash variant model IDs. Returns "" when the
// model does not carry an implicit default (caller's explicit thinking
// config wins regardless).
func DefaultVariantThinkingLevel(modelName string) string {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(modelName, "models/")))
	switch normalized {
	case "gemini-3.5-flash-high", "gemini-3.6-flash-high":
		return "high"
	case "gemini-3.5-flash-medium", "gemini-3.6-flash-medium":
		return "medium"
	case "gemini-3.5-flash-low", "gemini-3.6-flash-low":
		return "low"
	default:
		return ""
	}
}

// DefaultVariantThinkingBudget returns the implied numeric thinking budget for
// exact Gemini 3.7/3.8 Flash tier IDs (-high: -1, -medium: 4000, -low: 1000).
// Both families were captured from real AGY with identical numeric budgets:
// 3.7 from agy 1.1.13 on 2026-08-14, 3.8 from agy 1.1.24 on 2026-09-02, and
// the provider's own fetchAvailableModels metadata reports the same values.
// Returns (0, false) when the model is not a known numeric-budget tier.
func DefaultVariantThinkingBudget(modelName string) (int, bool) {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(modelName, "models/")))
	switch normalized {
	case "gemini-3.7-flash-high", "gemini-3.8-flash-high":
		return -1, true
	case "gemini-3.7-flash-medium", "gemini-3.8-flash-medium":
		return 4000, true
	case "gemini-3.7-flash-low", "gemini-3.8-flash-low":
		return 1000, true
	default:
		return 0, false
	}
}

// LowerNumericBudgetTierOnce returns the next exact real-AGY tier after a
// semantic-empty retry for the numeric-budget Flash families (3.7 and 3.8).
// Suffixless and already-low names are not lowerable.
func LowerNumericBudgetTierOnce(modelName string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(modelName, "models/")))
	switch normalized {
	case "gemini-3.7-flash-high":
		return "gemini-3.7-flash-medium", true
	case "gemini-3.7-flash-medium":
		return "gemini-3.7-flash-low", true
	case "gemini-3.8-flash-high":
		return "gemini-3.8-flash-medium", true
	case "gemini-3.8-flash-medium":
		return "gemini-3.8-flash-low", true
	default:
		return modelName, false
	}
}

// LowerGemini37TierOnce is the historical name retained for callers and tests
// written before Gemini 3.8 shared the same numeric-budget tier ladder.
func LowerGemini37TierOnce(modelName string) (string, bool) {
	return LowerNumericBudgetTierOnce(modelName)
}

// ApplyGemini37RetryThinkingBudget replaces level/budget aliases with the
// exact numeric budget captured for the selected real-AGY tier. This is used
// only after the semantic-empty retry policy intentionally lowers a tier.
func ApplyGemini37RetryThinkingBudget(body []byte, modelName string) []byte {
	return normalizeGemini37TierThinking(body, modelName)
}

// NormalizeGemini37BaseRequestBody converts the virtual suffixless picker's
// thinkingLevel into the exact numeric shape observed from real AGY. The
// caller must first resolve modelName to one of the three exact tier IDs.
func NormalizeGemini37BaseRequestBody(body []byte, modelName string) []byte {
	return normalizeGemini37TierThinking(body, modelName)
}

// IsNumericBudgetVirtualAlias reports whether the public model name is one of
// the suffixless virtual picker aliases whose slider selects an exact real-AGY
// tier with a captured numeric thinkingBudget (Gemini 3.7 and 3.8 Flash).
func IsNumericBudgetVirtualAlias(publicName string) bool {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(publicName), "models/")))
	return normalized == "gemini-3.7-flash" || normalized == "gemini-3.8-flash"
}

// NormalizeNumericBudgetTierBody converts a virtual suffixless picker's
// thinkingLevel into the exact numeric shape observed from real AGY. The
// caller must first resolve modelName to one exact tier ID.
func NormalizeNumericBudgetTierBody(body []byte, modelName string) []byte {
	return normalizeGemini37TierThinking(body, modelName)
}

func normalizeGemini37TierThinking(body []byte, modelName string) []byte {
	budget, ok := DefaultVariantThinkingBudget(modelName)
	if !ok || len(body) == 0 || !gjson.ValidBytes(body) {
		return body
	}

	thinkingPath := geminiThinkingConfigPath(body)
	bases := []string{"generationConfig.thinkingConfig", "config.thinkingConfig", "request.generationConfig.thinkingConfig", "request.config.thinkingConfig"}
	out := body
	for _, base := range bases {
		for _, key := range []string{"thinkingLevel", "thinking_level", "thinkingBudget", "thinking_budget"} {
			path := base + "." + key
			if gjson.GetBytes(out, path).Exists() {
				updated, err := sjson.DeleteBytes(out, path)
				if err != nil {
					return body
				}
				out = updated
			}
		}
	}

	updated, err := sjson.SetBytes(out, thinkingPath+".thinkingBudget", budget)
	if err != nil {
		return body
	}
	updated, err = sjson.SetBytes(updated, thinkingPath+".includeThoughts", true)
	if err != nil {
		return body
	}
	return updated
}

func geminiThinkingConfigPath(body []byte) string {
	if gjson.GetBytes(body, "request").IsObject() {
		if gjson.GetBytes(body, "request.generationConfig").IsObject() ||
			gjson.GetBytes(body, "request.generationConfig.thinkingConfig").IsObject() {
			return "request.generationConfig.thinkingConfig"
		}
		if gjson.GetBytes(body, "request.config").IsObject() ||
			gjson.GetBytes(body, "request.config.thinkingConfig").IsObject() {
			return "request.config.thinkingConfig"
		}
		return "request.generationConfig.thinkingConfig"
	}
	if gjson.GetBytes(body, "generationConfig").IsObject() ||
		gjson.GetBytes(body, "generationConfig.thinkingConfig").IsObject() {
		return "generationConfig.thinkingConfig"
	}
	if gjson.GetBytes(body, "config").IsObject() ||
		gjson.GetBytes(body, "config.thinkingConfig").IsObject() {
		return "config.thinkingConfig"
	}
	return "generationConfig.thinkingConfig"
}

// ApplyWireModelToBody rewrites the outgoing Antigravity request body so
// its top-level `model` field carries the wire-format model name, and
// fills in implicit thinkingConfig for variants that require one.
//
// Returns the input unchanged if the body is not valid JSON, has no
// `model` field, or already specifies a thinking configuration. The
// payload bytes are NEVER mutated in place — callers receive a fresh
// slice when changes are applied.
func ApplyWireModelToBody(body []byte) []byte {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return body
	}
	publicName := strings.TrimSpace(gjson.GetBytes(body, "model").String())
	if publicName == "" {
		return body
	}

	wire := ResolveWireFromBody(publicName, body)
	out := body
	if wire != publicName {
		if updated, err := sjson.SetBytes(out, "model", wire); err == nil {
			out = updated
		}
	}
	if IsNumericBudgetVirtualAlias(publicName) {
		out = NormalizeNumericBudgetTierBody(out, wire)
	} else if IsLevelTierVirtualAlias(publicName) {
		out = NormalizeLevelTierBody(out, wire)
	} else {
		out = applyDefaultThinkingLevel(out, publicName)
		out = applyDefaultThinkingBudget(out, publicName)
	}
	return out
}

// applyDefaultThinkingLevel injects thinkingConfig into the caller's bare,
// SDK config, or wrapped request shape for variants that imply one. Skipped when the caller already supplied an
// explicit thinking level OR budget (either camelCase or snake_case keys).
// Skipped when there is no implicit level for the given model.
func applyDefaultThinkingLevel(body []byte, publicModelName string) []byte {
	level := DefaultVariantThinkingLevel(publicModelName)
	if level == "" {
		return body
	}
	bases := []string{"generationConfig.thinkingConfig", "config.thinkingConfig", "request.generationConfig.thinkingConfig", "request.config.thinkingConfig"}
	for _, base := range bases {
		for _, key := range []string{"thinkingLevel", "thinking_level", "thinkingBudget", "thinking_budget"} {
			if gjson.GetBytes(body, base+"."+key).Exists() {
				return body
			}
		}
	}
	thinkingPath := "generationConfig.thinkingConfig"
	if gjson.GetBytes(body, "request").IsObject() {
		thinkingPath = "request.generationConfig.thinkingConfig"
	} else if gjson.GetBytes(body, "config").IsObject() {
		thinkingPath = "config.thinkingConfig"
	}
	updated, err := sjson.SetBytes(body, thinkingPath+".thinkingLevel", level)
	if err != nil {
		return body
	}
	if withThoughts, errSet := sjson.SetBytes(updated, thinkingPath+".includeThoughts", true); errSet == nil {
		updated = withThoughts
	}
	return updated
}

// applyDefaultThinkingBudget injects numeric thinkingBudget into the caller's bare,
// SDK config, or wrapped request shape for 3.7 variants. Skipped when the caller already supplied an
// explicit thinking level OR budget (either camelCase or snake_case keys).
func applyDefaultThinkingBudget(body []byte, publicModelName string) []byte {
	budget, ok := DefaultVariantThinkingBudget(publicModelName)
	if !ok {
		return body
	}
	bases := []string{"generationConfig.thinkingConfig", "config.thinkingConfig", "request.generationConfig.thinkingConfig", "request.config.thinkingConfig"}
	for _, base := range bases {
		for _, key := range []string{"thinkingLevel", "thinking_level", "thinkingBudget", "thinking_budget"} {
			if gjson.GetBytes(body, base+"."+key).Exists() {
				return body
			}
		}
	}
	thinkingPath := "generationConfig.thinkingConfig"
	if gjson.GetBytes(body, "request").IsObject() {
		thinkingPath = "request.generationConfig.thinkingConfig"
	} else if gjson.GetBytes(body, "config").IsObject() {
		thinkingPath = "config.thinkingConfig"
	}
	updated, err := sjson.SetBytes(body, thinkingPath+".thinkingBudget", budget)
	if err != nil {
		return body
	}
	if withThoughts, errSet := sjson.SetBytes(updated, thinkingPath+".includeThoughts", true); errSet == nil {
		updated = withThoughts
	}
	return updated
}

// ExtractSessionID returns the per-request session identifier from the
// Antigravity request body. Returns "" when none is present. Used to
// populate the `X-Machine-Session-Id` header on outbound calls so Google
// can correlate streamed turns with the originating Antigravity session.
func ExtractSessionID(body []byte) string {
	if len(body) == 0 || !gjson.ValidBytes(body) {
		return ""
	}
	return strings.TrimSpace(gjson.GetBytes(body, "request.sessionId").String())
}
