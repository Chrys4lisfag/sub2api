package service

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
)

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
	// End to end through the native resolver; "max" has no Claude tier above high.
	resolve := func(body string, req *antigravity.ClaudeRequest) string {
		wire, ok := agynative.ResolveModel("claude-opus-5-5", claudeEffortLevel([]byte(body), req))
		require.True(t, ok)
		return wire
	}
	require.Equal(t, "claude-opus-5-5-high", resolve(`{}`, thinking("enabled", 16384)))
	require.Equal(t, "claude-opus-5-5-medium", resolve(`{}`, nil))
	require.Equal(t, "claude-opus-5-5-high", resolve(`{"output_config":{"effort":"max"}}`, nil))
}

// Every current model must be schedulable on a default native account and on
// one with a custom mapping; retired models must not be.
func TestNativeAccountsMapOnlyCurrentModels(t *testing.T) {
	defaults := &Account{Platform: domain.PlatformAntigravityNative, Credentials: map[string]any{}}
	custom := &Account{
		Platform:    domain.PlatformAntigravityNative,
		Credentials: map[string]any{"model_mapping": map[string]any{"my-fast": "gemini-4-neon-low"}},
	}
	require.ElementsMatch(t, agynative.PublicModelIDs(), mapKeys(domain.DefaultAntigravityNativeModelMapping))
	for _, id := range agynative.PublicModelIDs() {
		require.Equal(t, id, mapAntigravityModel(defaults, id), "default native account lacks %s", id)
		require.Equal(t, id, mapAntigravityModel(custom, id), "custom-mapped native account lacks %s", id)
	}
	require.Equal(t, "gemini-4-neon-low", mapAntigravityModel(custom, "my-fast"))
	for _, retired := range []string{"gemini-3.8-flash", "gemini-3.8-flash-high", "gemini-4-argon", "gemini-4-argon-low", "gpt-oss-120b-medium", "claude-sonnet-4-6", "gemini-3.1-pro-high"} {
		require.Empty(t, mapAntigravityModel(defaults, retired), "default native account maps retired %s", retired)
		require.Empty(t, mapAntigravityModel(custom, retired), "custom native account maps retired %s", retired)
	}
	// The legacy antigravity platform keeps its own roster.
	legacy := &Account{Platform: domain.PlatformAntigravity, Credentials: map[string]any{}}
	require.Equal(t, "gemini-4-argon-low", mapAntigravityModel(legacy, "gemini-4-argon-low"))
	// Claude 5.5 must take the Claude path, Gemini 4 the Gemini path.
	require.True(t, nativeIsClaudeModel("claude-opus-5-5-high"))
	require.True(t, nativeSkipsToolInjection("claude-sonnet-5-5-low"))
	require.False(t, nativeSkipsToolInjection("gemini-4-neon-high"))
}

func mapKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestNativeResolveModel(t *testing.T) {
	cases := []struct{ model, effort, want string }{
		{"gemini-4-neon", "", "gemini-4-neon-medium"},
		{"gemini-4-neon", "XHIGH", "gemini-4-neon-xhigh"},
		{"gemini-4-neon", "100", "gemini-4-neon-xhigh"},
		{"gemini-4-neon", "minimal", "gemini-4-neon-low"},
		{"gemini-4-carbon", "xhigh", "gemini-4-carbon-high"}, // nearest lower tier
		{"gemini-4-carbon", "THINKING_LEVEL_UNSPECIFIED", "gemini-4-carbon-medium"},
		{"models/gemini-4-hydrogen-low", "high", "gemini-4-hydrogen-low"}, // an exact tier wins
		{"claude-sonnet-5-5", "low", "claude-sonnet-5-5-low"},
	}
	for _, tc := range cases {
		got, ok := agynative.ResolveModel(tc.model, tc.effort)
		require.True(t, ok, tc.model)
		require.Equal(t, tc.want, got, "%s/%s", tc.model, tc.effort)
	}
	for _, retired := range []string{"gemini-3.8-flash", "gemini-4-argon-high", "gpt-oss-120b-medium", "gemini-4-carbon-xhigh", "claude-opus-5-5-xhigh", ""} {
		_, ok := agynative.ResolveModel(retired, "")
		require.False(t, ok, retired)
	}
}
