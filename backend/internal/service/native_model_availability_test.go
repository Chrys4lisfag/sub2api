package service

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeModelAvailabilityRemembersPerAccountAndModelUntilExpiry(t *testing.T) {
	var a nativeModelAvailability
	now := time.Unix(1_800_000_000, 0)

	require.False(t, a.isUnavailable(42, "gemini-4-neon-high", now))
	a.markUnavailable(42, "gemini-4-neon-high", now)

	require.True(t, a.isUnavailable(42, "gemini-4-neon-high", now.Add(time.Minute)))
	require.True(t, a.isUnavailable(42, " Gemini-4-Neon-High ", now), "lookup is case and space insensitive")
	// The verdict is specific: another account, and another model on the same
	// account (account 67 served some Gemini 4 models but not others), are unaffected.
	require.False(t, a.isUnavailable(30, "gemini-4-neon-high", now))
	require.False(t, a.isUnavailable(42, "gemini-4-hydrogen-high", now))

	// The rollout may reach the account later, so the verdict expires.
	require.True(t, a.isUnavailable(42, "gemini-4-neon-high", now.Add(nativeModelUnavailableTTL-time.Second)))
	require.False(t, a.isUnavailable(42, "gemini-4-neon-high", now.Add(nativeModelUnavailableTTL)))
}

func TestNativeUpstreamModelNotFoundOnlyMatchesModelVerdicts(t *testing.T) {
	notFound := []byte(`{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`)
	require.True(t, nativeUpstreamModelNotFound(http.StatusNotFound, notFound))
	require.True(t, nativeUpstreamModelNotFound(http.StatusNotFound, []byte(`{"error":{"message":"Requested entity was not found."}}`)))

	// Same body under another status, and other 404s, are not model verdicts.
	require.False(t, nativeUpstreamModelNotFound(http.StatusBadRequest, notFound))
	require.False(t, nativeUpstreamModelNotFound(http.StatusNotFound, []byte(`<html>404</html>`)))
	require.False(t, nativeUpstreamModelNotFound(http.StatusNotFound, nil))
	require.False(t, nativeUpstreamModelNotFound(http.StatusTooManyRequests, []byte(`{"error":{"status":"RESOURCE_EXHAUSTED"}}`)))
}

func TestNativeModelUnavailableErrorShapes(t *testing.T) {
	g := nativeModelUnavailableError("gemini-4-neon-high", false)
	require.Equal(t, http.StatusNotFound, g.StatusCode)
	require.Equal(t, FailoverKindModelUnavailable, g.Kind)
	require.False(t, g.RetryableOnSameAccount)
	require.True(t, g.PassthroughVerbatim)
	require.JSONEq(t, `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`, string(g.ResponseBody))

	c := nativeModelUnavailableError("claude-opus-5-5-high", true)
	require.Equal(t, FailoverKindModelUnavailable, c.Kind)
	require.JSONEq(t, `{"type":"error","error":{"type":"not_found_error","message":"model claude-opus-5-5-high is not available on any configured account"}}`, string(c.ResponseBody))
}
