package service

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
)

// TestLiveLevelTierFamilies is the release gate for the Gemini 4 / Claude 5.5
// level-tier families. It drives the real resolver and envelope builder into
// the real provider endpoint and requires a non-empty answer.
//
// Gated on SUB2API_AGY_LIVE_CREDENTIALS_FILE (same file format as the other
// live tests). Logs model and status only — never credentials or content.
func TestLiveLevelTierFamilies(t *testing.T) {
	credFile := os.Getenv("SUB2API_AGY_LIVE_CREDENTIALS_FILE")
	if credFile == "" {
		t.Skip("skipping live test: SUB2API_AGY_LIVE_CREDENTIALS_FILE environment variable is not set")
	}
	data, err := os.ReadFile(credFile)
	require.NoError(t, err, "failed to read live credentials file")
	var creds liveCredentials
	require.NoError(t, json.Unmarshal(data, &creds), "failed to parse live credentials JSON")
	require.True(t, strings.HasPrefix(creds.Authorization, "Bearer "), "credentials authorization must be bearer")
	require.NotEmpty(t, creds.Project, "credentials project missing")

	endpoint, err := url.Parse(creds.URL)
	require.NoError(t, err, "failed to parse provider URL")
	require.Equal(t, "https", strings.ToLower(endpoint.Scheme))
	allowedHosts := map[string]bool{
		"daily-cloudcode-pa.googleapis.com":         true,
		"daily-cloudcode-pa.sandbox.googleapis.com": true,
	}
	require.True(t, allowedHosts[strings.ToLower(endpoint.Hostname())], "provider URL host is not allowlisted")
	require.Equal(t, "/v1internal:streamGenerateContent", endpoint.Path)
	endpoint.RawQuery = "alt=sse"
	endpoint.Fragment = ""
	endpoint.User = nil
	providerURL := endpoint.String()

	cases := []struct {
		name      string
		public    string
		level     string // caller thinkingLevel JSON literal; "" = none
		wantWire  string
		wantLevel string // expected thinkingLevel as raw JSON
	}{
		{"neon alias high", "gemini-4-neon", `"high"`, "gemini-4-neon-high", `"HIGH"`},
		{"neon alias xhigh", "gemini-4-neon", `"xhigh"`, "gemini-4-neon-xhigh", `100`},
		{"neon alias default", "gemini-4-neon", ``, "gemini-4-neon-medium", `"MEDIUM"`},
		{"carbon alias low", "gemini-4-carbon", `"low"`, "gemini-4-carbon-low", `"LOW"`},
		{"argon exact high", "gemini-4-argon-high", ``, "gemini-4-argon-high", `"HIGH"`},
		{"hydrogen exact xhigh", "gemini-4-hydrogen-xhigh", ``, "gemini-4-hydrogen-xhigh", `100`},
		{"claude opus exact low", "claude-opus-5-5-low", ``, "claude-opus-5-5-low", `"LOW"`},
		{"claude sonnet exact high", "claude-sonnet-5-5-high", ``, "claude-sonnet-5-5-high", `"HIGH"`},
	}

	client := &http.Client{Timeout: 120 * time.Second}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bare := []byte(`{"contents":[{"role":"user","parts":[{"text":"Reply with exactly: OK"}]}]}`)
			if tc.level != "" {
				bare = []byte(`{"contents":[{"role":"user","parts":[{"text":"Reply with exactly: OK"}]}],"generationConfig":{"thinkingConfig":{"thinkingLevel":` + tc.level + `}}}`)
			}
			wire := antigravity.ResolveWireFromBody(tc.public, bare)
			require.Equal(t, tc.wantWire, wire)
			if antigravity.IsLevelTierVirtualAlias(tc.public) {
				bare = antigravity.NormalizeLevelTierBody(bare, wire)
			}
			wrapped, err := wrapNativeV1Internal(creds.Project, wire, bare)
			require.NoError(t, err)

			require.Equal(t, tc.wantWire, gjson.GetBytes(wrapped, "model").String())
			require.Equal(t, tc.wantLevel, gjson.GetBytes(wrapped, "request.generationConfig.thinkingConfig.thinkingLevel").Raw)
			require.False(t, gjson.GetBytes(wrapped, "request.generationConfig.thinkingConfig.thinkingBudget").Exists())
			require.False(t, gjson.GetBytes(wrapped, "request.toolConfig").Exists())

			req, err := http.NewRequest(http.MethodPost, providerURL, bytes.NewReader(wrapped))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", creds.Authorization)
			req.Header.Set("User-Agent", creds.UserAgent)

			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("provider request failed for %s: %T", tc.name, err)
			}
			defer resp.Body.Close()
			t.Logf("case=%q wire=%s status=%d", tc.name, wire, resp.StatusCode)
			require.Equal(t, http.StatusOK, resp.StatusCode)

			hasText := false
			scanner := bufio.NewScanner(resp.Body)
			scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
			for scanner.Scan() && !hasText {
				line := scanner.Text()
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				for _, part := range gjson.Get(strings.TrimPrefix(line, "data: "), "response.candidates.0.content.parts").Array() {
					if !part.Get("thought").Bool() && strings.TrimSpace(part.Get("text").String()) != "" {
						hasText = true
						break
					}
				}
			}
			require.True(t, hasText, "expected a non-empty answer part")
		})
	}
}
