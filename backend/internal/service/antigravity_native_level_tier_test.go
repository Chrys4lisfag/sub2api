package service

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
)

// The envelope sub2api builds for a bare caller request must carry the same
// generation settings real agy.exe 1.5.18 sent in the hash-bound captures of
// 2026-11-28: the tier's thinkingLevel, includeThoughts, the family's
// maxOutputTokens, and no toolConfig.
func TestWrapNativeV1InternalLevelTierMatchesCapturedDefaults(t *testing.T) {
	cases := []struct {
		model  string
		level  any
		maxOut int64
	}{
		{"gemini-4-neon-high", "HIGH", 262144},
		{"gemini-4-neon-xhigh", int64(100), 262144},
		{"gemini-4-carbon-low", "LOW", 262144},
		{"gemini-4-argon-medium", "MEDIUM", 65536},
		{"gemini-4-hydrogen-xhigh", int64(100), 262144},
		{"claude-opus-5-5-high", "HIGH", 128000},
		{"claude-sonnet-5-5-low", "LOW", 128000},
	}
	for _, tc := range cases {
		t.Run(tc.model, func(t *testing.T) {
			out, err := wrapNativeV1Internal("proj", tc.model, []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
			require.NoError(t, err)

			require.Equal(t, tc.model, gjson.GetBytes(out, "model").String())
			gc := gjson.GetBytes(out, "request.generationConfig")
			require.Equal(t, tc.maxOut, gc.Get("maxOutputTokens").Int())
			require.True(t, gc.Get("thinkingConfig.includeThoughts").Bool())
			require.False(t, gc.Get("thinkingConfig.thinkingBudget").Exists(), "level-tier models carry a level, not a budget")

			level := gc.Get("thinkingConfig.thinkingLevel")
			if want, isNumber := tc.level.(int64); isNumber {
				require.Equal(t, gjson.Number, level.Type)
				require.Equal(t, want, level.Int())
			} else {
				require.Equal(t, gjson.String, level.Type)
				require.Equal(t, tc.level, level.String())
			}
			require.False(t, gjson.GetBytes(out, "request.toolConfig").Exists(), "real agy sends no toolConfig for these families")
		})
	}
}

func TestLevelTierDefaultsRespectExplicitCallerSettings(t *testing.T) {
	t.Run("an explicit caller budget is passed through, not replaced", func(t *testing.T) {
		out, err := wrapNativeV1Internal("p", "claude-opus-5-5-high",
			[]byte(`{"contents":[],"generationConfig":{"maxOutputTokens":4096,"thinkingConfig":{"thinkingBudget":512}}}`))
		require.NoError(t, err)
		tc := gjson.GetBytes(out, "request.generationConfig.thinkingConfig")
		require.Equal(t, int64(512), tc.Get("thinkingBudget").Int())
		require.False(t, tc.Get("thinkingLevel").Exists())
		require.Equal(t, int64(4096), gjson.GetBytes(out, "request.generationConfig.maxOutputTokens").Int())
	})

	t.Run("an explicit caller toolConfig survives", func(t *testing.T) {
		out, err := wrapNativeV1Internal("p", "gemini-4-neon-low",
			[]byte(`{"contents":[],"toolConfig":{"functionCallingConfig":{"mode":"ANY"}}}`))
		require.NoError(t, err)
		require.Equal(t, "ANY", gjson.GetBytes(out, "request.toolConfig.functionCallingConfig.mode").String())
	})

	t.Run("maxOutputTokens above the family limit is clamped", func(t *testing.T) {
		// Claude 5.5 answers 400 "max_tokens: 128001 > 128000" (live probe).
		out, err := wrapNativeV1Internal("p", "claude-sonnet-5-5-medium",
			[]byte(`{"contents":[],"generationConfig":{"maxOutputTokens":200000}}`))
		require.NoError(t, err)
		require.Equal(t, int64(128000), gjson.GetBytes(out, "request.generationConfig.maxOutputTokens").Int())
	})

	t.Run("a small Claude 5.5 ceiling keeps thinking on", func(t *testing.T) {
		// Unlike Claude 4.6, level-based thinking has no budget floor to
		// violate, so nothing is suppressed (max_tokens 1024 + LOW → 200 live).
		inner := map[string]any{"generationConfig": map[string]any{"maxOutputTokens": 1024}}
		_, suppressed := claudeThinkingSuppressed(inner, "claude-opus-5-5-low")
		require.False(t, suppressed)

		out, err := wrapNativeV1Internal("p", "claude-opus-5-5-low",
			[]byte(`{"contents":[],"generationConfig":{"maxOutputTokens":1024}}`))
		require.NoError(t, err)
		tc := gjson.GetBytes(out, "request.generationConfig.thinkingConfig")
		require.Equal(t, "LOW", tc.Get("thinkingLevel").String())
		require.True(t, tc.Get("includeThoughts").Bool())
	})
}

// Existing families must keep their proven shapes: this change is additive.
func TestLevelTierSupportLeavesExistingFamiliesUntouched(t *testing.T) {
	out, err := wrapNativeV1Internal("p", "gemini-3.8-flash-medium", []byte(`{"contents":[]}`))
	require.NoError(t, err)
	require.Equal(t, int64(4000), gjson.GetBytes(out, "request.generationConfig.thinkingConfig.thinkingBudget").Int())
	require.Equal(t, "NONE", gjson.GetBytes(out, "request.toolConfig.functionCallingConfig.mode").String())
	require.Equal(t, int64(16384), gjson.GetBytes(out, "request.generationConfig.maxOutputTokens").Int())

	out, err = wrapNativeV1Internal("p", "claude-sonnet-4-6", []byte(`{"contents":[]}`))
	require.NoError(t, err)
	require.Equal(t, int64(1024), gjson.GetBytes(out, "request.generationConfig.thinkingConfig.thinkingBudget").Int())
	require.Equal(t, int64(64000), gjson.GetBytes(out, "request.generationConfig.maxOutputTokens").Int())
}

// A semantic-empty retry hands wrapNativeV1Internal a prebuilt envelope with a
// lowered model; its stale directive must become the new tier's level.
func TestWrapNativeV1InternalPrebuiltEnvelopeFollowsLoweredLevelTier(t *testing.T) {
	prebuilt := []byte(`{"userAgent":"antigravity","model":"gemini-4-neon-xhigh","request":{"contents":[],"generationConfig":{"thinkingConfig":{"includeThoughts":true,"thinkingLevel":100}}}}`)
	out, err := wrapNativeV1Internal("p", "gemini-4-neon-high", prebuilt)
	require.NoError(t, err)
	require.Equal(t, "gemini-4-neon-high", gjson.GetBytes(out, "model").String())
	tc := gjson.GetBytes(out, "request.generationConfig.thinkingConfig")
	require.Equal(t, "HIGH", tc.Get("thinkingLevel").String())
	require.False(t, tc.Get("thinkingBudget").Exists())
}

func TestClaudeEffortLevelSelectsTierSignal(t *testing.T) {
	thinking := func(kind string, budget int) *antigravity.ClaudeRequest {
		return &antigravity.ClaudeRequest{Thinking: &antigravity.ThinkingConfig{Type: kind, BudgetTokens: budget}}
	}
	cases := []struct {
		name string
		body string
		req  *antigravity.ClaudeRequest
		want string
	}{
		{"no signal", `{}`, &antigravity.ClaudeRequest{}, ""},
		{"thinking disabled", `{}`, thinking("disabled", 8000), ""},
		{"adaptive without a budget", `{}`, thinking("adaptive", 0), ""},
		{"budget 1024", `{}`, thinking("enabled", 1024), "low"},
		{"budget 4096", `{}`, thinking("enabled", 4096), "low"},
		{"budget 8192", `{}`, thinking("enabled", 8192), "medium"},
		{"budget 16384", `{}`, thinking("enabled", 16384), "high"},
		{"budget 32768", `{}`, thinking("adaptive", 32768), "high"},
		{"output_config.effort wins over a budget", `{"output_config":{"effort":"HIGH"}}`, thinking("enabled", 1024), "high"},
		{"output_config.effort alone", `{"output_config":{"effort":"low"}}`, nil, "low"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, claudeEffortLevel([]byte(tc.body), tc.req))
		})
	}
	// End to end through alias resolution.
	require.Equal(t, "claude-opus-5-5-high", antigravity.ResolveLevelTierAlias("claude-opus-5-5", claudeEffortLevel([]byte(`{}`), thinking("enabled", 16384))))
	require.Equal(t, "claude-opus-5-5-medium", antigravity.ResolveLevelTierAlias("claude-opus-5-5", claudeEffortLevel([]byte(`{}`), nil)))
}

// A model a caller can request must be schedulable on a default account and on
// an account with a custom mapping, or the request dies before dispatch with
// "not supported by any configured account".
func TestLevelTierModelsAreMappedForDefaultAndCustomAccounts(t *testing.T) {
	custom := &Account{
		Platform:    domain.PlatformAntigravity,
		Credentials: map[string]any{"model_mapping": map[string]any{"gemini-3-flash": "gemini-3-flash"}},
	}
	for _, id := range antigravity.LevelTierPublicModelIDs() {
		require.Equal(t, id, domain.DefaultAntigravityModelMapping[id], "default mapping lacks %s", id)
		require.Equal(t, id, mapAntigravityModel(custom, id), "custom-mapped account lacks %s", id)
	}
	// Claude 5.5 must take the Claude path, Gemini 4 the Gemini path.
	require.True(t, nativeIsClaudeModel("claude-opus-5-5-high"))
	require.True(t, nativeSkipsToolInjection("claude-sonnet-5-5-low"))
	require.False(t, nativeSkipsToolInjection("gemini-4-neon-high"))
}
