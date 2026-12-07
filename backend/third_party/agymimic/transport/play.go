package transport

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

// NewPlay returns the transport for play.googleapis.com. Real agy.exe speaks
// HTTP/2 there: the same Go ClientHello with an ALPN list of "h2, http/1.1"
// (recorded from agy.exe 1.5.25, sha256 c6b97f2e…e954, connecting to
// play.googleapis.com on 2026-12-06; two hellos captured, identical).
//
// It is a separate constructor from New (the cloudcode-pa transport, pinned
// by TestClientHelloMatchesAgy): the only difference is the ALPN list, but
// the pin must not silently change, so the transports are built apart.
//
// Twin: Chrys4lisfag/omp-agy-direct relay/transport/play.go; apply any edit
// to both copies and keep TestClientHelloPlayMatchesAgy identical in both.
func NewPlay() *http.Transport {
	return &http.Transport{
		// ForceAttemptHTTP2 must be true: with it false and an h2 ALPN entry,
		// the server would negotiate HTTP/2 while the transport cannot speak
		// it. The flag wires Go's internal http2; it does not change the
		// ClientHello, which the pin test guards.
		ForceAttemptHTTP2:     true,
		TLSClientConfig:       &tls.Config{NextProtos: []string{"h2", "http/1.1"}},
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       5 * time.Minute,
		ResponseHeaderTimeout: 30 * time.Second,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}
}

// NewPlayClient wraps NewPlay in a client.
func NewPlayClient(timeout time.Duration) *http.Client {
	return &http.Client{Transport: NewPlay(), Timeout: timeout}
}
