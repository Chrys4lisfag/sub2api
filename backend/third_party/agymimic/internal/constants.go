// Package internal contains constants extracted from agy.exe (Antigravity CLI 1.0.2).
// Verified by:
//   - direct binary string analysis (IDA Pro IDB at agy.exe.i64)
//   - live wire capture via Frida hook on net_http.NewRequestWithContext
//   - cross-reference with NoeFabris/opencode-antigravity-auth
package internal

// OAuth client credentials baked into agy.exe.
// These belong to the "installed application" Google OAuth project that the
// Antigravity CLI itself ships with; same pair is in CLIProxyAPI's
// constants.go and NoeFabris's constants.ts.
const (
	OAuthClientID     = "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com"
	OAuthClientSecret = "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"
	OAuthRedirectPort = 51121
	OAuthRedirectURI  = "http://localhost:51121/oauth-callback"
)

// Scopes requested by agy.exe during OAuth.
// `cclog` and `experimentsandconfigs` are the Antigravity-specific scopes
// that distinguish agy from a generic Google OAuth client (e.g. Gemini CLI).
var OAuthScopes = []string{
	"https://www.googleapis.com/auth/cloud-platform",
	"https://www.googleapis.com/auth/userinfo.email",
	"https://www.googleapis.com/auth/userinfo.profile",
	"https://www.googleapis.com/auth/cclog",
	"https://www.googleapis.com/auth/experimentsandconfigs",
}

// Google OAuth/identity endpoints.
const (
	GoogleAuthEndpoint  = "https://accounts.google.com/o/oauth2/v2/auth"
	GoogleTokenEndpoint = "https://oauth2.googleapis.com/token"
	GoogleUserInfoV1    = "https://www.googleapis.com/oauth2/v1/userinfo?alt=json"
	GoogleUserInfoV2    = "https://www.googleapis.com/oauth2/v2/userinfo"
)

// Cloud Code (Antigravity) backend endpoints, in fallback order.
//
// EndpointDaily is what real agy.exe 1.5.18 uses for every v1internal call
// (loadCodeAssist, fetchAvailableModels, streamGenerateContent, …) — verified
// by hash-bound MITM capture on 2026-11-28 (sha256 a3c1da45…3221d). Earlier
// builds were observed on the .sandbox host, which still answers identically
// and is kept as the first fallback.
const (
	EndpointDaily           = "https://daily-cloudcode-pa.googleapis.com"
	EndpointDailySandbox    = "https://daily-cloudcode-pa.sandbox.googleapis.com"
	EndpointAutopushSandbox = "https://autopush-cloudcode-pa.sandbox.googleapis.com"
	EndpointProd            = "https://cloudcode-pa.googleapis.com"
)

// EndpointFallbacks is the order agy tries when one endpoint fails.
var EndpointFallbacks = []string{
	EndpointDaily,
	EndpointDailySandbox,
	EndpointAutopushSandbox,
	EndpointProd,
}

// LoadEndpoints is the order for `loadCodeAssist` (project discovery).
// Prod is best for managed project resolution.
var LoadEndpoints = []string{
	EndpointProd,
	EndpointDailySandbox,
	EndpointAutopushSandbox,
}

// API paths.
const (
	PathLoadCodeAssist       = "/v1internal:loadCodeAssist"
	PathOnboardUser          = "/v1internal:onboardUser"
	PathGenerateContent      = "/v1internal:generateContent"
	PathStreamGenerate       = "/v1internal:streamGenerateContent?alt=sse"
	PathCountTokens          = "/v1internal:countTokens"
	PathListExperiments      = "/v1internal:listExperiments"
	PathFetchUserInfo        = "/v1internal:fetchUserInfo"
	PathFetchAvailableModels = "/v1internal:fetchAvailableModels"
	PathRecordTrajectory     = "/v1internal:recordTrajectoryAnalytics"
)

// DefaultAntigravityVersion and DefaultBuildCL are the built-in agy identity,
// advertised until fingerprint has verified a newer release. Read from agy.exe
// 1.5.25 (windows_amd64, sha256 c6b97f2e…e954, 281153824 bytes, 2026-12-06;
// Go build "go1.28-20261102-RC01 cl/1012564305 +298f53e483
// X:boringcrypto,nogolistexportnewformat", which is not sent on the wire). The
// linux_amd64 1.5.25 build carries the same changelist. Real agy advertises
// the changelist in its User-Agent ("cl=<n>"). Version and changelist come
// from one release, so they are advertised only together.
// Twin: omp-agy-direct relay/cmd/agynative/identity.go builtinVersion /
// builtinBuildCL; keep the two in step.
const (
	DefaultAntigravityVersion = "1.5.25"
	DefaultBuildCL            = "1036773067"
)

// FallbackProjectID — hardcoded last-resort project; only used if loadCodeAssist
// AND onboardUser both fail to produce a cloudaicompanionProject for the user.
const FallbackProjectID = "rising-fact-p41fc"
