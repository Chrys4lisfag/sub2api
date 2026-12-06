package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	agynative "github.com/Wei-Shaw/sub2api/internal/pkg/antigravity_native"
)

type defaultMappingSyncRepoStub struct {
	AccountRepository
	got map[string]map[string]string
}

func (s *defaultMappingSyncRepoStub) SyncAntigravityDefaultModelMappings(_ context.Context, platform string, mapping map[string]string) (*AntigravityDefaultModelMappingSyncResult, error) {
	s.got[platform] = mapping
	return &AntigravityDefaultModelMappingSyncResult{ScannedAccounts: 2, EligibleAccounts: 1, UpdatedAccounts: 1, AddedMappings: 3}, nil
}

// The default-mapping sync gives legacy antigravity accounts the legacy
// mapping and antigravity_native accounts only the current native roster.
func TestSyncAntigravityDefaultModelMappingsPerPlatform(t *testing.T) {
	repo := &defaultMappingSyncRepoStub{got: map[string]map[string]string{}}
	svc := &adminServiceImpl{accountRepo: repo}

	result, err := svc.SyncAntigravityDefaultModelMappings(context.Background())
	require.NoError(t, err)
	require.Len(t, repo.got, 2)
	require.Equal(t, domain.DefaultAntigravityModelMapping, repo.got[PlatformAntigravity])
	native := repo.got[PlatformAntigravityNative]
	require.Equal(t, domain.DefaultAntigravityNativeModelMapping, native)
	require.Len(t, native, 22)
	for from, to := range native {
		require.True(t, agynative.IsServed(from), from)
		require.Equal(t, from, to)
	}
	require.NotContains(t, native, "gemini-3.8-flash")
	require.Equal(t, &AntigravityDefaultModelMappingSyncResult{ScannedAccounts: 4, EligibleAccounts: 2, UpdatedAccounts: 2, AddedMappings: 6}, result)
}
