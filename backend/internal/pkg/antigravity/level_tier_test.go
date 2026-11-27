package antigravity

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// Every row is one hash-bound agy.exe 1.5.18 capture (2026-11-28): the exact
// wire ID, the thinkingLevel it carried and its maxOutputTokens.
func TestLevelTierContractMatchesCapturedAgy1518(t *testing.T) {
	captured := []struct {
		model  string
		level  any
		maxOut int
	}{
		{"gemini-4-neon-low", "LOW", 262144},
		{"gemini-4-neon-medium", "MEDIUM", 262144},
		{"gemini-4-neon-high", "HIGH", 262144},
		{"gemini-4-neon-xhigh", 100, 262144},
		{"gemini-4-hydrogen-low", "LOW", 262144},
		{"gemini-4-hydrogen-medium", "MEDIUM", 262144},
		{"gemini-4-hydrogen-high", "HIGH", 262144},
		{"gemini-4-hydrogen-xhigh", 100, 262144},
		{"gemini-4-carbon-low", "LOW", 262144},
		{"gemini-4-carbon-medium", "MEDIUM", 262144},
		{"gemini-4-carbon-high", "HIGH", 262144},
		{"gemini-4-argon-low", "LOW", 65536},
		{"gemini-4-argon-medium", "MEDIUM", 65536},
		{"gemini-4-argon-high", "HIGH", 65536},
		{"claude-opus-5-5-low", "LOW", 128000},
		{"claude-opus-5-5-medium", "MEDIUM", 128000},
		{"claude-opus-5-5-high", "HIGH", 128000},
		{"claude-sonnet-5-5-low", "LOW", 128000},
		{"claude-sonnet-5-5-medium", "MEDIUM", 128000},
		{"claude-sonnet-5-5-high", "HIGH", 128000},
	}
	for _, tc := range captured {
		t.Run(tc.model, func(t *testing.T) {
			require.True(t, IsLevelTierModel(tc.model))
			require.False(t, IsLevelTierVirtualAlias(tc.model))

			level, ok := LevelTierThinkingLevel(tc.model)
			require.True(t, ok)
			require.Equal(t, tc.level, level)

			maxOut, ok := LevelTierMaxOutputTokens(tc.model)
			require.True(t, ok)
			require.Equal(t, tc.maxOut, maxOut)

			// Exact tier IDs are identity on the wire, whatever the body says.
			require.Equal(t, tc.model, AntigravityWireModel(tc.model))
			body := []byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"low"}}}`)
			require.Equal(t, tc.model, ResolveWireFromBody(tc.model, body))
		})
	}
}

func TestLevelTierRejectsTiersThatDoNotExistUpstream(t *testing.T) {
	for _, model := range []string{
		"gemini-4-carbon-xhigh",  // Carbon has no xhigh tier
		"gemini-4-argon-xhigh",   // nor does Argon
		"claude-opus-5-5-xhigh",  // nor Claude 5.5
		"gemini-4-neon-ultra",    // unknown tier
		"gemini-4-neon-highest",  // prefix of nothing real
		"gemini-4-neonx-high",    // different family
		"claude-opus-5-5-high-x", // trailing garbage
		"gemini-3.8-flash-high",  // numeric-budget family, not level-tier
	} {
		require.False(t, IsLevelTierModel(model), model)
		_, ok := LevelTierThinkingLevel(model)
		require.False(t, ok, model)
	}
}

func TestResolveLevelTierAliasFromEffort(t *testing.T) {
	cases := []struct {
		alias, level, want string
	}{
		{"gemini-4-neon", "", "gemini-4-neon-medium"},
		{"gemini-4-neon", "minimal", "gemini-4-neon-low"},
		{"gemini-4-neon", "low", "gemini-4-neon-low"},
		{"gemini-4-neon", "MEDIUM", "gemini-4-neon-medium"},
		{"gemini-4-neon", "high", "gemini-4-neon-high"},
		{"gemini-4-neon", "xhigh", "gemini-4-neon-xhigh"},
		{"gemini-4-neon", "100", "gemini-4-neon-xhigh"},
		{"gemini-4-hydrogen", "max", "gemini-4-hydrogen-xhigh"},
		// No xhigh tier: the highest real tier is used, never an invented ID.
		{"gemini-4-carbon", "xhigh", "gemini-4-carbon-high"},
		{"claude-opus-5-5", "max", "claude-opus-5-5-high"},
		{"claude-sonnet-5-5", "low", "claude-sonnet-5-5-low"},
		{"models/gemini-4-argon", "high", "gemini-4-argon-high"},
		{"gemini-4-neon", "nonsense", "gemini-4-neon-medium"},
		// Non-aliases pass through untouched.
		{"gemini-4-neon-high", "low", "gemini-4-neon-high"},
		{"gemini-3.8-flash", "high", "gemini-3.8-flash"},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, ResolveLevelTierAlias(tc.alias, tc.level), "%s @ %q", tc.alias, tc.level)
	}
}

func TestResolveWireFromBodyResolvesLevelTierAliases(t *testing.T) {
	bare := func(level string) []byte {
		return []byte(`{"contents":[],"generationConfig":{"thinkingConfig":{"thinkingLevel":` + level + `}}}`)
	}
	require.Equal(t, "gemini-4-neon-high", ResolveWireFromBody("gemini-4-neon", bare(`"high"`)))
	require.Equal(t, "gemini-4-neon-xhigh", ResolveWireFromBody("gemini-4-neon", bare(`100`)))
	require.Equal(t, "gemini-4-argon-low", ResolveWireFromBody("gemini-4-argon", bare(`"LOW"`)))
	// SDK and wrapped shapes are honored too.
	require.Equal(t, "gemini-4-carbon-high", ResolveWireFromBody("gemini-4-carbon", []byte(`{"config":{"thinkingConfig":{"thinkingLevel":"high"}}}`)))
	require.Equal(t, "gemini-4-hydrogen-low", ResolveWireFromBody("gemini-4-hydrogen", []byte(`{"request":{"generationConfig":{"thinkingConfig":{"thinkingLevel":"low"}}}}`)))
	// No body, invalid body, or no level: the medium tier — never the bare
	// alias, which upstream answers with 404.
	require.Equal(t, "gemini-4-neon-medium", ResolveWireFromBody("gemini-4-neon", nil))
	require.Equal(t, "gemini-4-neon-medium", ResolveWireFromBody("gemini-4-neon", []byte(`not json`)))
	require.Equal(t, "gemini-4-neon-medium", ResolveWireFromBody("gemini-4-neon", []byte(`{"contents":[]}`)))
	require.Equal(t, "claude-opus-5-5-medium", AntigravityWireModel("claude-opus-5-5"))
}

func TestLowerLevelTierOnceWalksDownOneTier(t *testing.T) {
	steps := map[string]string{
		"gemini-4-neon-xhigh":    "gemini-4-neon-high",
		"gemini-4-neon-high":     "gemini-4-neon-medium",
		"gemini-4-neon-medium":   "gemini-4-neon-low",
		"gemini-4-carbon-high":   "gemini-4-carbon-medium",
		"claude-opus-5-5-medium": "claude-opus-5-5-low",
	}
	for from, want := range steps {
		got, ok := LowerLevelTierOnce(from)
		require.True(t, ok, from)
		require.Equal(t, want, got)
	}
	for _, floor := range []string{"gemini-4-neon-low", "gemini-4-neon", "gemini-3.8-flash-high", "unknown"} {
		got, ok := LowerLevelTierOnce(floor)
		require.False(t, ok, floor)
		require.Equal(t, floor, got)
	}
}

func TestNormalizeLevelTierBodyReplacesEveryStaleDirective(t *testing.T) {
	t.Run("bare body: level and budget replaced, other fields untouched", func(t *testing.T) {
		body := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"temperature":0.3,"thinkingConfig":{"thinkingLevel":"low","thinkingBudget":4000}}}`)
		out := NormalizeLevelTierBody(body, "gemini-4-neon-high")
		tc := gjson.GetBytes(out, "generationConfig.thinkingConfig")
		require.Equal(t, "HIGH", tc.Get("thinkingLevel").String())
		require.True(t, tc.Get("includeThoughts").Bool())
		require.False(t, tc.Get("thinkingBudget").Exists())
		require.Equal(t, 0.3, gjson.GetBytes(out, "generationConfig.temperature").Float())
		require.Equal(t, "hi", gjson.GetBytes(out, "contents.0.parts.0.text").String())
	})

	t.Run("xhigh is written as the number 100", func(t *testing.T) {
		out := NormalizeLevelTierBody([]byte(`{"generationConfig":{"thinkingConfig":{"thinkingLevel":"xhigh"}}}`), "gemini-4-neon-xhigh")
		level := gjson.GetBytes(out, "generationConfig.thinkingConfig.thinkingLevel")
		require.Equal(t, gjson.Number, level.Type)
		require.Equal(t, int64(100), level.Int())
	})

	t.Run("wrapped envelope keeps its shape", func(t *testing.T) {
		body := []byte(`{"model":"x","request":{"generationConfig":{"thinkingConfig":{"thinkingBudget":16384}}}}`)
		out := NormalizeLevelTierBody(body, "claude-opus-5-5-high")
		require.Equal(t, "HIGH", gjson.GetBytes(out, "request.generationConfig.thinkingConfig.thinkingLevel").String())
		require.False(t, gjson.GetBytes(out, "request.generationConfig.thinkingConfig.thinkingBudget").Exists())
		require.False(t, gjson.GetBytes(out, "generationConfig").Exists())
	})

	t.Run("snake_case directives are removed as well", func(t *testing.T) {
		out := NormalizeLevelTierBody([]byte(`{"config":{"thinkingConfig":{"thinking_level":"low","thinking_budget":1}}}`), "gemini-4-argon-medium")
		tc := gjson.GetBytes(out, "config.thinkingConfig")
		require.Equal(t, "MEDIUM", tc.Get("thinkingLevel").String())
		require.False(t, tc.Get("thinking_level").Exists())
		require.False(t, tc.Get("thinking_budget").Exists())
	})

	t.Run("non-level-tier models and bad input are returned unchanged", func(t *testing.T) {
		body := []byte(`{"generationConfig":{"thinkingConfig":{"thinkingBudget":4000}}}`)
		require.Equal(t, string(body), string(NormalizeLevelTierBody(body, "gemini-3.8-flash-medium")))
		require.Equal(t, "nope", string(NormalizeLevelTierBody([]byte("nope"), "gemini-4-neon-high")))
		require.Nil(t, NormalizeLevelTierBody(nil, "gemini-4-neon-high"))
	})
}

func TestApplyWireModelToBodyResolvesLevelTierAlias(t *testing.T) {
	out := ApplyWireModelToBody([]byte(`{"model":"gemini-4-neon","request":{"generationConfig":{"thinkingConfig":{"thinkingLevel":"high","thinkingBudget":123}}}}`))
	require.Equal(t, "gemini-4-neon-high", gjson.GetBytes(out, "model").String())
	require.Equal(t, "HIGH", gjson.GetBytes(out, "request.generationConfig.thinkingConfig.thinkingLevel").String())
	require.False(t, gjson.GetBytes(out, "request.generationConfig.thinkingConfig.thinkingBudget").Exists())
}

func TestLevelTierPublicModelIDsAreAllListedAndResolvable(t *testing.T) {
	ids := LevelTierPublicModelIDs()
	require.Len(t, ids, 26)
	seen := map[string]bool{}
	for _, id := range ids {
		require.False(t, seen[id], "duplicate %s", id)
		seen[id] = true
		// Whatever a caller may request must resolve to a real exact tier.
		require.True(t, IsLevelTierModel(AntigravityWireModel(id)), id)
	}
}
