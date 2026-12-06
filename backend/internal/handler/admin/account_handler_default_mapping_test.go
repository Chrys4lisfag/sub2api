package admin

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/domain"
)

// The default mapping endpoint answers the native roster for
// platform=antigravity_native and the legacy mapping otherwise.
func TestGetAntigravityDefaultModelMappingByPlatform(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	handler := NewAccountHandler(newStubAdminService(), nil, nil, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil, nil)
	router.GET("/api/v1/admin/accounts/antigravity/default-model-mapping", handler.GetAntigravityDefaultModelMapping)

	for query, want := range map[string]map[string]string{
		"":                             domain.DefaultAntigravityModelMapping,
		"?platform=antigravity":        domain.DefaultAntigravityModelMapping,
		"?platform=antigravity_native": domain.DefaultAntigravityNativeModelMapping,
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/admin/accounts/antigravity/default-model-mapping"+query, nil))
		require.Equal(t, http.StatusOK, rec.Code, query)
		var body struct {
			Data map[string]string `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), query)
		require.Equal(t, want, body.Data, query)
	}
}
