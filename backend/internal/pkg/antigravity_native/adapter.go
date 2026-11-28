// Package antigravity_native is a thin adapter that exposes the
// github.com/koval/agymimic SDK as sub2api's "Antigravity Native" backend.
//
// It coexists with internal/pkg/antigravity (the legacy in-tree client).
// Both target the same upstream (daily-cloudcode-pa.sandbox.googleapis.com)
// but the native variant routes through agymimic's self-contained Go client,
// which owns its own:
//   - PKCE OAuth flow
//   - per-account deterministic identity (installation_id, connection_id,
//     fake DESKTOP-XXXXXXX\<user> instance label) derived from the email
//     so the same Google account always advertises the same machine
//   - Unleash organic-traffic mimic loop
//
// Use NewProxyHTTPClient to build an http.Client whose Transport honors a
// sub2api proxy URL string ("http://user:pass@host:port" or "socks5://..."),
// then feed that client into both OAuth helpers (auth.*WithClient) and the
// API client (api.WithHTTPClient).
package antigravity_native

import (
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/proxyutil"
	"github.com/koval/agymimic/api"
	agyauth "github.com/koval/agymimic/auth"
	agytransport "github.com/koval/agymimic/transport"
)

// NewProxyHTTPClient returns an *http.Client whose Transport routes every
// outbound request through proxyURL. proxyURL == "" → direct.
//
// Supports http/https/socks5/socks5h schemes. http/https proxies use
// CONNECT tunneling via Transport.Proxy. SOCKS5 uses x/net/proxy's
// dialer via Transport.DialContext (shared proxyutil package — same
// implementation the legacy gateway and tlsfingerprint paths use).
//
// Auth in URL ("user:pass@host:port") is forwarded automatically:
//   - http/https: Proxy-Authorization header added by Go stdlib
//   - socks5h:    SOCKS5 USERNAME/PASSWORD subnegotiation
func NewProxyHTTPClient(proxyURL string, timeout time.Duration) (*http.Client, error) {
	tr := defaultTransport()
	if proxyURL != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return nil, fmt.Errorf("parse proxy url: %w", err)
		}
		if err := proxyutil.ConfigureTransportProxy(tr, u); err != nil {
			return nil, fmt.Errorf("configure proxy: %w", err)
		}
	}
	return &http.Client{Transport: tr, Timeout: timeout}, nil
}

// defaultTransport returns the transport every native account uses, with or
// without a proxy. It is agymimic's: HTTP/1.1 only, agy.exe's TLS ClientHello
// and a connection pool sized for concurrent agent turns.
func defaultTransport() *http.Transport {
	return agytransport.New()
}

// NewAPIClient builds an agymimic api.Client for one account using its
// stored tokens and an optional proxy URL.
//
// The returned client refreshes tokens on its own and keeps its own
// per-account identity (already deterministic — derived from t.Email by
// auth.EnsureIdentity at login time). Just hand it requests; it handles
// the rest of the wire protocol.
func NewAPIClient(t *agyauth.Tokens, proxyURL string, timeout time.Duration) (*api.Client, error) {
	httpc, err := NewProxyHTTPClient(proxyURL, timeout)
	if err != nil {
		return nil, err
	}
	return api.New(t, api.WithHTTPClient(httpc)), nil
}
