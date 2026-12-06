package migrations

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
)

func TestMigration181_PrunesRetiredTargetsOfNativeAccountsOnly(t *testing.T) {
	content, err := FS.ReadFile("181_prune_retired_antigravity_native_models.sql")
	require.NoError(t, err)
	sql := string(content)

	// Only native accounts; the legacy antigravity platform keeps its mappings.
	require.Contains(t, sql, "a.platform = 'antigravity_native'")
	require.NotContains(t, sql, "IN ('antigravity'")
	require.Contains(t, sql, "a.deleted_at IS NULL")
	require.Contains(t, sql, "jsonb_typeof(a.credentials->'model_mapping') = 'object'")
	// Entries are kept by target, so custom keys pointing at a current model survive.
	require.Contains(t, sql, "(e.value #>> '{}') IN (SELECT id FROM current_models)")
	// Idempotent: rows already pruned are not rewritten.
	require.Contains(t, sql, "pruned.mapping IS DISTINCT FROM (a.credentials->'model_mapping')")

	// The kept set is exactly the roster the native gateway serves.
	block := sql[strings.Index(sql, "current_models(id) AS ("):strings.Index(sql, "pruned AS (")]
	var kept []string
	for _, m := range regexp.MustCompile(`\('([a-z0-9.\-]+)'\)`).FindAllStringSubmatch(block, -1) {
		kept = append(kept, m[1])
	}
	require.ElementsMatch(t, agynative.PublicModelIDs(), kept)
}
