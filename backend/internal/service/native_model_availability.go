package service

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
)

// Upstream rolls new models out per account. Observed in production on
// 2026-11-28, right after Gemini 4 and Claude 5.5 were onboarded: 9 of the
// pool's accounts answered 404 "Requested entity was not found." for those
// wire IDs while one account served them. Every request therefore walked the
// non-entitled accounts first, and the failover loop's linear backoff
// (0+1+…+8 s) turned a 2 s request into 40 s.
//
// nativeModelAvailability remembers, per account and exact wire model, that
// upstream said "not found", so the next request skips that account without a
// network round trip. Entries expire so an account is re-probed as the
// rollout reaches it. In-memory only: a restart simply re-learns it.
type nativeModelAvailability struct {
	entries sync.Map // "accountID|wireModel" -> time.Time (expiry)
}

// nativeModelUnavailableTTL bounds how long a "not found" answer is trusted.
const nativeModelUnavailableTTL = 30 * time.Minute

func nativeModelAvailabilityKey(accountID int64, wireModel string) string {
	return strconv.FormatInt(accountID, 10) + "|" + strings.ToLower(strings.TrimSpace(wireModel))
}

func (a *nativeModelAvailability) markUnavailable(accountID int64, wireModel string, now time.Time) {
	a.entries.Store(nativeModelAvailabilityKey(accountID, wireModel), now.Add(nativeModelUnavailableTTL))
}

func (a *nativeModelAvailability) isUnavailable(accountID int64, wireModel string, now time.Time) bool {
	key := nativeModelAvailabilityKey(accountID, wireModel)
	raw, ok := a.entries.Load(key)
	if !ok {
		return false
	}
	if expiry, _ := raw.(time.Time); now.Before(expiry) {
		return true
	}
	a.entries.Delete(key)
	return false
}

// nativeUpstreamModelNotFound recognizes upstream's "this account cannot see
// this model" answer: HTTP 404 with google.rpc status NOT_FOUND. Other 404s
// (a wrong path would be an HTML page) are not treated as model verdicts.
func nativeUpstreamModelNotFound(status int, raw []byte) bool {
	if status != http.StatusNotFound {
		return false
	}
	if strings.EqualFold(gjson.GetBytes(raw, "error.status").String(), "NOT_FOUND") {
		return true
	}
	return strings.Contains(strings.ToLower(gjson.GetBytes(raw, "error.message").String()), "requested entity was not found")
}

// nativeModelUnavailableError is returned instead of calling upstream for an
// account already known not to serve wireModel. The body mirrors upstream's
// own answer so that, if no account serves the model, the caller sees the
// same 404 it would have received anyway.
func nativeModelUnavailableError(wireModel string, anthropicShape bool) *UpstreamFailoverError {
	body := `{"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}}`
	if anthropicShape {
		body = fmt.Sprintf(`{"type":"error","error":{"type":"not_found_error","message":"model %s is not available on any configured account"}}`, jsonEscape(wireModel))
	}
	return &UpstreamFailoverError{
		StatusCode:          http.StatusNotFound,
		ResponseBody:        []byte(body),
		ResponseHeaders:     http.Header{"Content-Type": []string{"application/json"}},
		PassthroughVerbatim: !anthropicShape,
		Kind:                FailoverKindModelUnavailable,
	}
}
