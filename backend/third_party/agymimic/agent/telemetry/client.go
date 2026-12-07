package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"sync"
	"time"
)

// Uploader is the per-account Clearcut client. It buffers encoded LogEvents
// and flushes them to play.googleapis.com/log as one POST per log source,
// then remembers the upload outcomes so the next 2992 window record reports
// them truthfully.
//
// Flushes are performed ONLY by a background worker on a manager-lifetime
// context; request handlers just enqueue (Add / RequestFlush), so a stalled
// play endpoint can never block or delay a generation. Shutdown drains the
// worker with its own bounded context, sending the 2992 window with
// is_final=true before exit.
type Uploader struct {
	endpoint string
	httpc    *http.Client // per-account client (proxy + play transport); nil = shared
	post     func(ctx context.Context, body []byte, gzipBody bool) (status int, wireLen int, err error)

	install   *Install // the account's own identity; nil = process-wide
	installMu sync.Mutex

	mu          sync.Mutex
	events      [][]byte // encoded LogEvents, FIFO
	token       string   // account bearer token for the play POST
	window      Window   // accumulator for the next 2992 record
	winStart    int64
	winStartSet bool
	seq         int64
	backlog     int64
	closed      bool
	failures    int // consecutive flush failures, for the log cap

	flushCh    chan struct{} // signal: events pending, flush soon
	workerOnce sync.Once
	logf       func(format string, a ...any)
}

// flushThreshold: the capture shows 27/20/19 events per upload during a busy
// session; 15 keeps a long session streaming at a similar cadence.
const flushThreshold = 15

// flushDelay is how long the worker waits after a RequestFlush before it
// posts — enough to batch a step+generator+hooks burst into one upload, the
// way the real client's ~10s upload gaps do.
const flushDelay = 250 * time.Millisecond

// gzipThreshold: the capture sends a 188-byte payload raw and gzips 12KB
// ones; compressing from 1KB up matches those sizes.
const gzipThreshold = 1024

// maxBuffered bounds the queue; overflow drops the OLDEST events and counts
// them into the window's backlog, the real client's drop-oldest behavior.
const maxBuffered = 512

// NewUploader returns an uploader posting to the play endpoint. logf is
// used at most once per failed flush.
func NewUploader(endpoint string, logf func(string, ...any)) *Uploader {
	u := &Uploader{endpoint: endpoint, logf: logfOrDefault(logf), flushCh: make(chan struct{}, 1)}
	u.post = u.httpPost
	return u
}

func logfOrDefault(logf func(string, ...any)) func(string, ...any) {
	if logf != nil {
		return logf
	}
	return func(string, ...any) {}
}

// Start runs the background flush worker until ctx is cancelled. It is
// idempotent; Shutdown ends it.
func (u *Uploader) Start(ctx context.Context) {
	u.workerOnce.Do(func() {
		go u.worker(ctx)
	})
}

// worker performs every upload: on a flush request (after a short batching
// delay), on the interval while events are pending, and once at the end.
func (u *Uploader) worker(ctx context.Context) {
	ticker := time.NewTicker(flushDelay)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-u.flushCh:
			// small batching delay so a completed call's whole burst
			// (step + generator + hooks) leaves in one upload.
			select {
			case <-ctx.Done():
				return
			case <-time.After(flushDelay):
			}
			u.flush(ctx, false)
		case <-ticker.C:
			u.mu.Lock()
			pending := len(u.events)
			u.mu.Unlock()
			if pending > 0 {
				u.flush(ctx, false)
			}
		}
	}
}

// Add enqueues one encoded LogEvent.
func (u *Uploader) Add(event []byte) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return
	}
	u.events = append(u.events, event)
	if !u.winStartSet {
		u.winStartSet = true
		u.winStart = now().UnixMilli()
	}
	if len(u.events) > maxBuffered {
		drop := len(u.events) - maxBuffered
		u.events = u.events[drop:]
		u.backlog += int64(drop)
	}
}

// RequestFlush asks the worker to flush soon (non-blocking; called after a
// completed generation so one-shot runs upload without waiting for a timer).
func (u *Uploader) RequestFlush() {
	u.mu.Lock()
	closed := u.closed
	u.mu.Unlock()
	if closed {
		return
	}
	select {
	case u.flushCh <- struct{}{}:
	default:
	}
}

// FlushForTests performs a synchronous flush; only tests use it.
func (u *Uploader) FlushForTests(ctx context.Context) { u.flush(ctx, false) }

// Shutdown performs the final flush with its own bounded context — NOT the
// cancelled worker context — posts the 2992 window with is_final=true, and
// stops accepting events. It never runs longer than timeout.
func (u *Uploader) Shutdown(timeout time.Duration) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return
	}
	u.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	u.flush(ctx, true)
	u.mu.Lock()
	u.closed = true
	u.mu.Unlock()
}

// flush posts the buffered events and, on the final call, the window record.
func (u *Uploader) flush(ctx context.Context, final bool) {
	u.mu.Lock()
	events := u.events
	u.events = nil
	start := u.winStart
	u.mu.Unlock()
	if len(events) == 0 && !final {
		return
	}
	startMs := now().UnixMilli()
	payload := buildLogRequest(logSourceJetski, events, now().UnixMilli())
	status, _, err := u.post(ctx, payload, len(payload) >= gzipThreshold)
	endMs := now().UnixMilli()
	up := WindowUpload{
		StartMs: startMs, EndMs: endMs,
		Attempted: int64(len(events)), Status: int64(status),
		Uploaded: int64(len(events)), Removed: int64(len(events)),
		PayloadSize: int64(len(payload)), Final: final,
	}
	if err != nil {
		up.Status = 0
		up.Uploaded = 0
		u.mu.Lock()
		u.backlog += int64(len(events))
		u.failures++
		n := u.failures
		u.mu.Unlock()
		if n <= 1 || n%20 == 0 { // one line per flush failure at most
			u.logf("telemetry: upload failed (%d events held): %v", len(events), err)
		}
	} else if status/100 != 2 {
		up.Uploaded = 0
		u.mu.Lock()
		u.backlog += int64(len(events))
		u.mu.Unlock()
		// Retryable server errors go back to the front, FIFO order kept.
		if status/100 == 5 {
			u.mu.Lock()
			u.events = append(events, u.events...)
			u.mu.Unlock()
		}
		u.mu.Lock()
		u.failures = 0
		u.mu.Unlock()
	} else {
		u.mu.Lock()
		u.failures = 0
		u.mu.Unlock()
	}
	u.mu.Lock()
	u.window.Uploads = append(u.window.Uploads, up)
	u.window.Records += int64(len(events))
	u.window.EndMs = endMs
	var winBytes []byte
	if final {
		// Build the window under the lock, but POST it after unlocking:
		// httpPost re-locks u.mu for the token.
		winBytes = u.buildWindowLocked(final, start, endMs)
	}
	u.mu.Unlock()
	if winBytes != nil {
		_, _, _ = u.post(ctx, winBytes, len(winBytes) >= gzipThreshold)
	}
}

// buildWindowLocked encodes the accumulated 2992 window record as its own
// LogRequest and resets the accounting. Caller holds u.mu; the POST itself
// happens outside the lock (httpPost takes u.mu for the token).
func (u *Uploader) buildWindowLocked(final bool, startMs, endMs int64) []byte {
	if !u.winStartSet {
		startMs = endMs - 1
	}
	win := Window{
		Sequence: u.seq, StartMs: startMs, EndMs: endMs,
		Records: u.window.Records, Final: final, LoggerID: u.loggerIDLocked(),
		Uploads: u.window.Uploads,
	}
	body := buildLogEvent(now().UnixMilli(), 0, buildWindowExt(win))
	payload := buildLogRequest(logSourceMetalog, [][]byte{body}, now().UnixMilli())
	u.seq++
	u.window = Window{}
	u.backlog = 0
	u.winStart = endMs
	u.winStartSet = false
	return payload
}

func (u *Uploader) loggerIDLocked() uint64 {
	u.installMu.Lock()
	defer u.installMu.Unlock()
	if u.install != nil {
		return u.install.LoggerID
	}
	// Fall back to the process-wide identity only when the account's own
	// was never installed (tests, unknown account).
	installMu.Lock()
	defer installMu.Unlock()
	if install != nil {
		return install.LoggerID
	}
	return 0
}

// SetInstall installs the account's own telemetry identity (installation
// UUID and logger id). A pool of accounts on one host must not share one
// logger id: the 2992 window receipts would link them exactly the way the
// events must not.
func (u *Uploader) SetInstall(inst *Install) {
	u.installMu.Lock()
	u.install = inst
	u.installMu.Unlock()
}

// SetToken arms the account bearer token the play POST is authorized with.
func (u *Uploader) SetToken(token string) {
	u.mu.Lock()
	u.token = token
	u.mu.Unlock()
}

// SetHTTPClient installs the account's own HTTP client (its proxy plus the
// pinned play transport), so the play POST leaves through the same egress
// as the account's cloudcode-pa calls. Nil is ignored (shared client stays).
func (u *Uploader) SetHTTPClient(hc *http.Client) {
	if hc == nil {
		return
	}
	u.mu.Lock()
	u.httpc = hc
	u.mu.Unlock()
}

// httpPost sends one LogRequest the way the capture shows: POST to /log,
// Content-Type application/octet-stream, gzip when large, no custom
// User-Agent (Go's Go-http-client/2.0 over the h2 transport matches).
func (u *Uploader) httpPost(ctx context.Context, payload []byte, gz bool) (status int, wireLen int, err error) {
	body := payload
	if gz {
		var b bytes.Buffer
		zw := gzip.NewWriter(&b)
		_, _ = zw.Write(payload)
		_ = zw.Close()
		body = b.Bytes()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, 0, err
	}
	req.ContentLength = int64(len(body))
	req.Header.Set("Content-Type", "application/octet-stream")
	u.mu.Lock()
	token := u.token
	httpc := u.httpc
	u.mu.Unlock()
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if gz {
		req.Header.Set("Content-Encoding", "gzip")
	}
	req.Header.Set("Accept-Encoding", "gzip")
	// The account's own client (per-account proxy) when armed; the shared
	// pinned play client otherwise.
	if httpc == nil {
		httpc = sharedPlayClient()
	}
	resp, err := httpc.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	return resp.StatusCode, len(body), nil
}

var (
	playClientMu sync.RWMutex
	playClient   *http.Client
)

// sharedPlayClient returns the process play client, building the default
// (over the pinned play transport) on first use.
func sharedPlayClient() *http.Client {
	playClientMu.RLock()
	c := playClient
	playClientMu.RUnlock()
	if c != nil {
		return c
	}
	playClientMu.Lock()
	defer playClientMu.Unlock()
	if playClient == nil {
		playClient = &http.Client{Transport: playTransport}
	}
	return playClient
}

// playTransport is installed by the host (relay main / gateway) via
// SetPlayTransport so the ClientHello stays pinned and testable; the
// default is only a fallback.
var playTransport http.RoundTripper = http.DefaultTransport

// SetPlayTransport installs the h2 transport used for play.googleapis.com.
// Replacing it re-arms the shared client too; per-uploader clients armed
// with SetHTTPClient are untouched.
func SetPlayTransport(rt http.RoundTripper) {
	if rt == nil {
		return
	}
	playTransport = rt
	playClientMu.Lock()
	playClient = &http.Client{Transport: rt}
	playClientMu.Unlock()
}
