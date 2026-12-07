package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// captureServer records every play POST.
type captureServer struct {
	mu       sync.Mutex
	bodies   [][]byte
	gzipped  []bool
	headers  []http.Header
	statuses []int // response codes to return, one per request (default 200)
	auth     []string
	srv      *httptest.Server
	block    chan struct{} // non-nil: hang every request until closed
}

func newCaptureServer() *captureServer {
	cs := &captureServer{}
	cs.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cs.block != nil {
			<-cs.block
		}
		body, _ := io.ReadAll(r.Body)
		cs.mu.Lock()
		idx := len(cs.bodies)
		cs.bodies = append(cs.bodies, body)
		cs.gzipped = append(cs.gzipped, r.Header.Get("Content-Encoding") == "gzip")
		cs.headers = append(cs.headers, r.Header.Clone())
		cs.auth = append(cs.auth, r.Header.Get("Authorization"))
		status := 200
		if idx < len(cs.statuses) {
			status = cs.statuses[idx]
		} else if len(cs.statuses) > 0 {
			status = cs.statuses[len(cs.statuses)-1]
		}
		cs.mu.Unlock()
		w.WriteHeader(status)
	}))
	return cs
}

func (cs *captureServer) url() string { return cs.srv.URL + "/log" }
func (cs *captureServer) count() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return len(cs.bodies)
}

func (cs *captureServer) body(i int) []byte {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.bodies[i]
}

func testUploader(t *testing.T, url string) *Uploader {
	t.Helper()
	u := NewUploader(url, func(format string, a ...any) { t.Logf(format, a...) })
	return u
}

func eventOfSize(n int) []byte {
	return buildLogEvent(int64(n), 5, buildAnalyticsExt(testConfig(), "test_event", nil))
}

func TestFlushThreshold(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.Start(ctx)
	for i := 0; i < flushThreshold-1; i++ {
		u.Add(eventOfSize(i))
	}
	time.Sleep(200 * time.Millisecond)
	if cs.count() != 0 {
		t.Fatalf("flushed before threshold: %d", cs.count())
	}
	u.Add(eventOfSize(flushThreshold))
	deadline := time.Now().Add(2 * time.Second)
	for cs.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if cs.count() != 1 {
		t.Fatalf("no flush at threshold: %d", cs.count())
	}
}

func TestRequestFlushAfterGeneration(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.Start(ctx)
	u.Add(eventOfSize(1)) // well below threshold
	u.RequestFlush()      // a generation completed
	deadline := time.Now().Add(2 * time.Second)
	for cs.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if cs.count() != 1 {
		t.Fatalf("RequestFlush did not flush: %d", cs.count())
	}
}

func TestGzipThresholdAndHeaders(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	u.SetToken("test-token-value")

	// Small payload: no gzip.
	small := buildLogRequest(logSourceJetski, [][]byte{eventOfSize(1)}, 1000)
	st, _, err := u.post(context.Background(), small, len(small) >= gzipThreshold)
	if err != nil || st != 200 {
		t.Fatalf("small post: %v %d", err, st)
	}
	if cs.gzipped[0] {
		t.Fatal("small payload was gzipped")
	}

	// Large payload: gzip + Content-Encoding header + octet-stream type.
	big := bytes.Repeat([]byte{0x61}, 4096)
	payload := buildLogRequest(logSourceJetski, [][]byte{big}, 1000)
	st, wire, err := u.post(context.Background(), payload, true)
	if err != nil || st != 200 {
		t.Fatalf("big post: %v %d", err, st)
	}
	if !cs.gzipped[1] {
		t.Fatal("large payload not gzipped")
	}
	if cs.headers[1].Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("content-type %q", cs.headers[1].Get("Content-Type"))
	}
	if cs.auth[1] != "Bearer test-token-value" {
		t.Fatal("authorization missing on play POST")
	}
	if ua := cs.headers[1].Get("User-Agent"); !strings.HasPrefix(ua, "Go-http-client/") {
		t.Fatalf("User-Agent is not Go's default: %q", ua)
	}
	// The stored body gunzips to the payload.
	zr, err := gzip.NewReader(bytes.NewReader(cs.body(1)))
	if err != nil {
		t.Fatalf("stored body is not gzip: %v", err)
	}
	plain, _ := io.ReadAll(zr)
	if !bytes.Equal(plain, payload) {
		t.Fatal("gunzipped body differs from payload")
	}
	_ = wire
}

func TestWindowMathSuccess500AndDrop(t *testing.T) {
	cs := newCaptureServer()
	cs.statuses = []int{200, 500, 400, 200}
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.Start(ctx)
	for i := range 3 {
		u.Add(eventOfSize(i + 1))
		u.RequestFlush()
		deadline := time.Now().Add(2 * time.Second)
		for cs.count() <= i && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if cs.count() < 3 {
		t.Fatalf("uploads: %d", cs.count())
	}
	// Shutdown sends the final flush + the 2992 window record.
	u.Shutdown(2 * time.Second)
	cs.mu.Lock()
	n := len(cs.bodies)
	var last []byte
	for i := n - 1; i >= 0; i-- {
		if bytes.Contains(cs.bodies[i], varintBytes(2, 2992)) {
			last = cs.bodies[i]
			break
		}
	}
	cs.mu.Unlock()
	if last == nil {
		t.Fatalf("no 2992 window POST among %d", n)
	}
	// The window reports the real outcomes: statuses must include 200, 500, 400.
	var statuses []int
	for _, want := range []int{200, 500, 400} {
		if !bytes.Contains(last, varintBytes(upHTTPStatus, uint64(want))) {
			statuses = append(statuses, want)
		}
	}
	if len(statuses) > 0 {
		t.Fatalf("window missing upload statuses %v", statuses)
	}
	if !isFinalWindow(last) {
		t.Fatal("shutdown window lacks is_final")
	}
}

func varintBytes(field, v uint64) []byte {
	var w buf
	w.varint(field, v)
	return w.raw()
}

func TestSequenceMonotonic(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.Start(ctx)
	u.Add(eventOfSize(1))
	u.Shutdown(1 * time.Second)
	if cs.count() < 1 {
		t.Fatal("no upload")
	}
	// Second lifecycle: a new uploader with the same logger id sends seq 0
	// again only if no prior window; here one process's second window gets
	// seq 1.
	u2 := testUploader(t, cs.url())
	u2.seq = u.seq
	u2.Add(eventOfSize(2))
	u2.Shutdown(1 * time.Second)
	if u2.seq <= u.seq {
		t.Fatalf("sequence not monotonic: %d then %d", u.seq, u2.seq)
	}
}

func TestShutdownIsFinalAndBounded(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the worker ctx is ALREADY cancelled (stdin close path)
	u.Start(ctx)
	u.Add(eventOfSize(1))
	start := time.Now()
	u.Shutdown(1500 * time.Millisecond)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Shutdown took %v, want bounded ~1.5s", d)
	}
	if cs.count() < 1 {
		t.Fatalf("final flush never uploaded: %d", cs.count())
	}
	// The 2992 window record must carry is_final=true.
	cs.mu.Lock()
	last := cs.bodies[len(cs.bodies)-1]
	cs.mu.Unlock()
	if !isFinalWindow(last) {
		t.Fatal("final window lacks is_final")
	}
}

func isFinalWindow(payload []byte) bool {
	// window is at ext.10; field 17 = 1.
	return bytes.Contains(payload, varintBytes(winFinal, 1))
}

func TestQueueBoundingDropsOldest(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	// No worker: events stay buffered.
	for i := 0; i < maxBuffered+10; i++ {
		u.Add(eventOfSize(i + 1))
	}
	u.mu.Lock()
	n := len(u.events)
	dropped := u.backlog
	u.mu.Unlock()
	if n != maxBuffered {
		t.Fatalf("buffer holds %d, want %d", n, maxBuffered)
	}
	if dropped != 10 {
		t.Fatalf("backlog %d, want 10", dropped)
	}
	// Oldest (first 10) events were dropped: first event's time is event 11.
	u.mu.Lock()
	first := u.events[0]
	u.mu.Unlock()
	fields, _ := Fields(first)
	var timeMS uint64
	var num uint64
	for _, kv := range fields {
		n, _ := uvarint(kv[0])
		if n == 1 {
			timeMS, _ = uvarint(kv[1])
		}
	}
	_ = num
	if timeMS != 11 {
		t.Fatalf("oldest kept event is #%d, want #11 (drop-oldest)", timeMS)
	}
}

func TestGenerationNeverBlockedByHungServer(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	cs.block = make(chan struct{})
	defer close(cs.block)
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.Start(ctx)
	// A completed generation while the play endpoint hangs: RequestFlush must
	// return immediately.
	done := make(chan struct{})
	go func() {
		defer close(done)
		u.Add(eventOfSize(1))
		u.RequestFlush()
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("RequestFlush blocked on a hung server")
	}
}

func TestKillSwitchZeroRequests(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	t.Setenv(EnabledEnv, "off")
	m := NewManager(cs.url(), t.TempDir(), true, nil)
	if !m.Off() {
		t.Fatal("env kill switch failed")
	}
	if m.Account("acct") != nil {
		t.Fatal("account uploader created while disabled")
	}
	if m.EmitterFor("acct", "traj") != nil {
		t.Fatal("emitter created while disabled")
	}
	m.Shutdown(0) // must not panic
	if cs.count() != 0 {
		t.Fatalf("%d play requests attempted while disabled", cs.count())
	}
	// Flag path.
	m2 := NewManager(cs.url(), t.TempDir(), false, nil)
	if !m2.Off() {
		t.Fatal("flag kill switch failed")
	}
}

func TestNoTokenLeak(t *testing.T) {
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	u.SetToken("SECRET-TOKEN-DO-NOT-LEAK")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u.Start(ctx)
	u.Add(eventOfSize(1))
	u.RequestFlush()
	deadline := time.Now().Add(2 * time.Second)
	for cs.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if cs.count() == 0 {
		t.Fatal("no upload")
	}
	// The body must not contain the token: the Authorization header carries
	// it, the payload never does.
	if bytes.Contains(cs.body(0), []byte("SECRET-TOKEN-DO-NOT-LEAK")) {
		t.Fatal("token leaked into a telemetry body")
	}
	for _, h := range cs.headers {
		if strings.Contains(h.Get("Authorization"), "SECRET-TOKEN-DO-NOT-LEAK") {
			return // expected: only the header carries it
		}
	}
	t.Log("note: Authorization header carries the token (as the real client does)")
}

func TestStdinCloseMidBuffer(t *testing.T) {
	// The relay-exit path: worker context cancelled (stdin closed) while
	// events are still buffered; Shutdown must deliver them plus a final
	// window within its bound.
	cs := newCaptureServer()
	defer cs.srv.Close()
	u := testUploader(t, cs.url())
	ctx, cancel := context.WithCancel(context.Background())
	u.Start(ctx)
	for i := 0; i < 5; i++ {
		u.Add(eventOfSize(i + 1))
	}
	cancel() // simulate stdin close killing the manager ctx
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	u.Shutdown(2 * time.Second)
	if d := time.Since(start); d > 2500*time.Millisecond {
		t.Fatalf("shutdown took %v", d)
	}
	if cs.count() < 1 {
		t.Fatal("final flush lost buffered events")
	}
	if !isFinalWindow(cs.body(cs.count() - 1)) {
		t.Fatal("window is_final missing on shutdown")
	}
}
