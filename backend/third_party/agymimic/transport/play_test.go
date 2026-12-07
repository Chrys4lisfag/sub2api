package transport

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

// TestClientHelloPlayMatchesAgy pins the play.googleapis.com ClientHello
// against a fresh capture of agy.exe 1.5.25 (sha256 c6b97f2e…e954,
// 2026-12-06, recorded with a pass-through CONNECT proxy; both captured
// hellos identical). Every field matches the cloudcode hello except ALPN,
// which lists h2 first, exactly as the real client offers it there.
func TestClientHelloPlayMatchesAgy(t *testing.T) {
	want := clientHello{
		ciphers: []uint16{
			0xc02b, 0xc02f, 0xc02c, 0xc030, 0xcca9, 0xcca8, 0xc009, 0xc013, 0xc00a, 0xc014,
			0x1301, 0x1302, 0x1303,
		},
		extensions: []uint16{0, 11, 65281, 23, 18, 5, 10, 13, 50, 16, 43, 51},
		groups:     []uint16{4588, 4587, 4589, 29, 23, 24, 25},
		keyShares:  []uint16{4588, 29},
		sigAlgs: []uint16{
			0x0904, 0x0905, 0x0906, 0x0804, 0x0403, 0x0807, 0x0805, 0x0806,
			0x0401, 0x0501, 0x0601, 0x0503, 0x0603,
		},
		versions: []uint16{0x0304, 0x0303},
		alpn:     []string{"h2", "http/1.1"},
	}

	cfg := NewPlay().TLSClientConfig.Clone()
	cfg.ServerName = "play.googleapis.com"
	got := parseClientHello(t, recordClientHello(t, cfg))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("play ClientHello drifted from agy.exe\n got: %+v\nwant: %+v", got, want)
	}

	// And the cloudcode transport's ALPN stays http/1.1 only.
	cc := New().TLSClientConfig.Clone()
	cc.ServerName = "daily-cloudcode-pa.googleapis.com"
	if hello := parseClientHello(t, recordClientHello(t, cc)); !reflect.DeepEqual(hello.alpn, []string{"http/1.1"}) {
		t.Fatalf("cloudcode transport ALPN changed: %v", hello.alpn)
	}
}

// TestPlayTransportSpeaksH2 proves the play transport really negotiates
// HTTP/2 end to end (ForceAttemptHTTP2 wiring), not just that its hello
// offers h2. The httptest TLS server picks h2 from the ALPN list; the
// client must speak it and see ProtoMajor 2.
func TestPlayTransportSpeaksH2(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	tr := NewPlay()
	tr.TLSClientConfig.InsecureSkipVerify = true // test cert is self-signed
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second}
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("h2 request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 2 {
		t.Fatalf("play transport negotiated HTTP/%d.%d, want HTTP/2", resp.ProtoMajor, resp.ProtoMinor)
	}
}
