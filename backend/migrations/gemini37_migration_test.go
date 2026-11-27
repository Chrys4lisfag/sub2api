package migrations

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMigration177_ReplacesGemini37ModelMapping(t *testing.T) {
	content, err := FS.ReadFile("177_replace_gemini37_model_mapping.sql")
	require.NoError(t, err)

	sql := string(content)

	// Asserts three exact identity mappings are added
	require.Contains(t, sql, `"gemini-3.7-flash-high": "gemini-3.7-flash-high"`)
	require.Contains(t, sql, `"gemini-3.7-flash-medium": "gemini-3.7-flash-medium"`)
	require.Contains(t, sql, `"gemini-3.7-flash-low": "gemini-3.7-flash-low"`)

	// Asserts conditional removal of erroneous suffixless identity mapping
	require.Contains(t, sql, "a.credentials->'model_mapping'->>'gemini-3.7-flash' = 'gemini-3.7-flash'")
	require.Contains(t, sql, "- 'gemini-3.7-flash'")

	// Asserts platforms targeted
	require.Contains(t, sql, "a.platform IN ('antigravity', 'antigravity_native')")
}

func TestMigration178_AddsGemini37VirtualAliasWithoutOverridingCustomMapping(t *testing.T) {
	content, err := FS.ReadFile("178_add_gemini37_virtual_alias.sql")
	require.NoError(t, err)

	sql := string(content)
	require.Contains(t, sql, `"gemini-3.7-flash": "gemini-3.7-flash"`)
	require.Contains(t, sql, "defaults.mapping || (a.credentials->'model_mapping')")
	require.NotContains(t, sql, "(a.credentials->'model_mapping') || defaults.mapping")
	require.Contains(t, sql, "a.platform IN ('antigravity', 'antigravity_native')")
	require.Contains(t, sql, "a.deleted_at IS NULL")
	require.Contains(t, sql, "a.credentials->'model_mapping' <> '{}'::jsonb")
}

func TestMigration179_AddsGemini38VirtualAliasWithoutOverridingCustomMapping(t *testing.T) {
	content, err := FS.ReadFile("179_add_gemini38_virtual_alias.sql")
	require.NoError(t, err)

	sql := string(content)
	require.Contains(t, sql, `"gemini-3.8-flash": "gemini-3.8-flash"`)
	// Existing per-account mapping must win over the injected default.
	require.Contains(t, sql, "defaults.mapping || (a.credentials->'model_mapping')")
	require.Contains(t, sql, "a.deleted_at IS NULL")
	require.Contains(t, sql, "jsonb_typeof(a.credentials->'model_mapping') = 'object'")
	require.NotContains(t, sql, "gemini-3.8-flash-high")
}

func TestMigration180_AddsGemini4AndClaude55WithoutOverridingCustomMapping(t *testing.T) {
	content, err := FS.ReadFile("180_add_gemini4_claude55_models.sql")
	require.NoError(t, err)

	sql := string(content)
	// Virtual aliases and exact tiers, including the xhigh tiers that only
	// Neon and Hydrogen have.
	for _, id := range []string{
		"gemini-4-neon", "gemini-4-neon-xhigh", "gemini-4-hydrogen-xhigh",
		"gemini-4-carbon-high", "gemini-4-argon-low",
		"claude-opus-5-5", "claude-opus-5-5-high", "claude-sonnet-5-5-low",
	} {
		require.Contains(t, sql, `"`+id+`": "`+id+`"`)
	}
	require.NotContains(t, sql, "gemini-4-carbon-xhigh")
	require.NotContains(t, sql, "claude-opus-5-5-xhigh")
	// Existing per-account mapping must win over the injected defaults.
	require.Contains(t, sql, "defaults.mapping || (a.credentials->'model_mapping')")
	require.Contains(t, sql, "a.deleted_at IS NULL")
	require.Contains(t, sql, "jsonb_typeof(a.credentials->'model_mapping') = 'object'")
	require.Contains(t, sql, "a.credentials->'model_mapping' <> '{}'::jsonb")
}
