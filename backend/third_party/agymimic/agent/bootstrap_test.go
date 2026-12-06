// Twin: omp-agy-direct relay/cmd/agynative/bootstrap_test.go; keep the two in step.

package agent

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	I "github.com/koval/agymimic/internal"
)

// upstreamCall is one request the fake Google received.
type upstreamCall struct {
	label  string
	method string
	host   string
	path   string
	query  string
	header http.Header
	body   string
}

// fakeGoogle answers every host an account calls; a redirecting transport
// sends all of them to it with the original Host kept.
type fakeGoogle struct {
	srv     *httptest.Server
	delay   time.Duration
	mu      sync.Mutex
	calls   []upstreamCall
	counts  map[string]int
	status  map[string]func(n int) int // label -> status of its n-th call (0: 200)
	project string
}

func callLabel(host, path string) string {
	switch host {
	case "www.googleapis.com":
		return "userinfo"
	case I.AvatarHost:
		return "avatar"
	case "aicode.googleapis.com":
		return "fetchConfig"
	}
	return pathLabel(path)
}

func newFakeGoogle(t *testing.T) *fakeGoogle {
	g := &fakeGoogle{delay: 10 * time.Millisecond, counts: map[string]int{}, status: map[string]func(int) int{}, project: "aicode-consumers"}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		label := callLabel(r.Host, r.URL.Path)
		g.mu.Lock()
		g.counts[label]++
		n := g.counts[label]
		g.calls = append(g.calls, upstreamCall{label, r.Method, r.Host, r.URL.Path, r.URL.RawQuery, r.Header.Clone(), string(body)})
		statusOf := g.status[label]
		project := g.project
		g.mu.Unlock()
		time.Sleep(g.delay)
		if statusOf != nil {
			if status := statusOf(n); status != 0 {
				w.WriteHeader(status)
				fmt.Fprintf(w, `{"error":{"code":%d}}`, status)
				return
			}
		}
		switch label {
		case "userinfo":
			if r.Header.Get("Authorization") != "Bearer tok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprintf(w, `{"id":"1","email":"a@example.com","picture":"https://%s/a/pic=s96-c"}`, I.AvatarHost)
		case "avatar":
			_, _ = w.Write([]byte("\x89PNG"))
		case "loadCodeAssist":
			fmt.Fprintf(w, `{"cloudaicompanionProject":%q}`, project)
		case "fetchAvailableModels":
			_, _ = w.Write([]byte(catalogFixture))
		case "retrieveUserQuotaSummary":
			_, _ = w.Write([]byte(`{"groups":[]}`))
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	t.Cleanup(g.srv.Close)
	return g
}

type redirectTransport struct{ target string }

func (rt redirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	out.URL.Scheme = "http"
	out.URL.Host = rt.target
	out.Host = req.URL.Host
	return http.DefaultTransport.RoundTrip(out)
}

func (g *fakeGoogle) count(label string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.counts[label]
}

func (g *fakeGoogle) snapshot() []upstreamCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

type harness struct {
	google   *fakeGoogle
	caller   Caller
	catalogs *Catalogs
	accounts *Accounts
	mu       sync.Mutex
	logged   []string
	stored   []string
}

func newHarness(t *testing.T) *harness {
	h := &harness{google: newFakeGoogle(t), catalogs: NewCatalogs()}
	h.caller = Caller{
		HTTP:  &http.Client{Transport: redirectTransport{h.google.srv.Listener.Addr().String()}},
		Token: func(context.Context) (string, error) { return "tok", nil },
	}
	h.accounts = NewAccounts(h.catalogs, nil, func(format string, a ...any) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.logged = append(h.logged, fmt.Sprintf(format, a...))
	}, func(key string, _ *Catalog) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.stored = append(h.stored, key)
	})
	return h
}

func (h *harness) boot(t *testing.T, key string) *AccountState {
	t.Helper()
	st := h.accounts.Ensure(key, h.caller)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !WaitFor(ctx, st.Done()) {
		t.Fatal("bootstrap did not finish")
	}
	return st
}

func labels(calls []upstreamCall) []string {
	out := make([]string, len(calls))
	for i, c := range calls {
		out[i] = c.label
	}
	return out
}

func sameSet(a, b []string) bool {
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

var aclBody = regexp.MustCompile(`^\{"trajectoryId":"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"\}$`)

// An account's bootstrap sends agy's start-up sequence: same calls, phases,
// headers and bodies, then the trajectory's ACL.
func TestBootstrapRunsAgySequence(t *testing.T) {
	h := newHarness(t)
	st := h.boot(t, "acct-1")
	sess, _ := NewSessions().Advance("c", 1, true)
	h.accounts.WriteTrajectoryAcls(context.Background(), h.caller, sess)
	calls := h.google.snapshot()

	var avatars []int
	var rest []upstreamCall
	for i, c := range calls {
		if c.host == "play.googleapis.com" {
			t.Fatalf("telemetry sent: %+v", c)
		}
		if c.label == "avatar" {
			avatars = append(avatars, i)
			continue
		}
		rest = append(rest, c)
	}
	phases := [][]string{
		{"userinfo", "loadCodeAssist"},
		{"fetchAdminControls", "fetchUserInfo", "fetchAvailableModels", "retrieveUserQuotaSummary"},
		{"loadCodeAssist"},
		{"userinfo", "listExperiments", "fetchUserInfo"},
		{"loadCodeAssist", "fetchConfig", "fetchConfig"},
		{"writeTrajectoryAcls"},
	}
	at := 0
	for i, phase := range phases {
		if at+len(phase) > len(rest) || !sameSet(labels(rest[at:at+len(phase)]), phase) {
			t.Fatalf("phase %d: want %v, sequence %v", i, phase, labels(calls))
		}
		at += len(phase)
	}
	if at != len(rest) {
		t.Fatalf("extra calls: %v", labels(rest[at:]))
	}
	index := func(label string, nth int) int {
		for i, c := range calls {
			if c.label == label {
				if nth == 0 {
					return i
				}
				nth--
			}
		}
		return -1
	}
	if len(avatars) != 2 || avatars[0] < index("userinfo", 0) || avatars[1] < index("userinfo", 1) || avatars[1] > index("loadCodeAssist", 2) {
		t.Fatalf("avatar positions %v in %v", avatars, labels(calls))
	}

	ua := I.AntigravityUA("")
	for _, c := range calls {
		got := map[string]string{}
		for k := range c.header {
			got[k] = c.header.Get(k)
		}
		delete(got, "Content-Length")
		want := map[string]string{"Accept-Encoding": "gzip"}
		switch c.label {
		case "userinfo":
			want["User-Agent"], want["Authorization"] = "Go-http-client/1.1", "Bearer tok"
		case "avatar":
			want["User-Agent"] = "Go-http-client/1.1"
			if c.path != "/a/pic=s96-c" {
				t.Errorf("avatar path %q", c.path)
			}
		case "fetchConfig":
			want["User-Agent"], want["Authorization"] = ua, "Bearer tok"
		default:
			want["User-Agent"], want["Authorization"], want["Content-Type"] = ua, "Bearer tok", "application/json"
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s headers %v, want %v", c.label, got, want)
		}
		wantMethod, wantBody := http.MethodPost, `{"project":"aicode-consumers"}`
		switch c.label {
		case "userinfo", "avatar", "fetchConfig":
			wantMethod, wantBody = http.MethodGet, ""
		case "loadCodeAssist":
			wantBody = LoadCodeAssistBody
		case "writeTrajectoryAcls":
			m := aclBody.FindStringSubmatch(c.body)
			if m == nil || m[1] != sess.TrajectoryID {
				t.Fatalf("ACL body %q, trajectory %s", c.body, sess.TrajectoryID)
			}
			wantBody = c.body
		}
		if c.method != wantMethod || c.body != wantBody || c.query != "" {
			t.Errorf("%s: %s %q ?%s, want %s %q", c.label, c.method, c.body, c.query, wantMethod, wantBody)
		}
	}
	if st.Project() != ConsumerProject {
		t.Fatalf("project %q", st.Project())
	}
	if h.catalogs.Peek("acct-1") == nil || len(h.stored) != 1 || h.stored[0] != "acct-1" {
		t.Fatalf("catalog not stored: %v", h.stored)
	}
	if st.FreshQuota() == nil || st.FreshLoadCodeAssist() == nil {
		t.Fatal("quota or loadCodeAssist answer not kept")
	}
	if len(h.logged) != 0 {
		t.Errorf("logged %v", h.logged)
	}
}

// The project loadCodeAssist names is the one every later call sends.
func TestBootstrapSendsLoadCodeAssistProject(t *testing.T) {
	h := newHarness(t)
	h.google.project = "managed-project-1"
	st := h.boot(t, "acct-1")
	if st.Project() != "managed-project-1" {
		t.Fatalf("project %q", st.Project())
	}
	for _, c := range h.google.snapshot() {
		if c.label == "fetchAvailableModels" && c.body != `{"project":"managed-project-1"}` {
			t.Fatalf("fetchAvailableModels body %q", c.body)
		}
	}
}

// Concurrent first uses of one account bootstrap it once; another account
// gets its own.
func TestBootstrapOncePerAccount(t *testing.T) {
	h := newHarness(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.boot(t, "acct-1")
		}()
	}
	wg.Wait()
	for label, want := range map[string]int{
		"userinfo": 2, "avatar": 2, "loadCodeAssist": 3, "fetchAdminControls": 1, "fetchUserInfo": 2,
		"fetchAvailableModels": 1, "retrieveUserQuotaSummary": 1, "listExperiments": 1, "fetchConfig": 2,
	} {
		if got := h.google.count(label); got != want {
			t.Errorf("%s called %d times, want %d", label, got, want)
		}
	}
	h.boot(t, "acct-1")
	if got := h.google.count("fetchAdminControls"); got != 1 {
		t.Fatalf("same account bootstrapped again (%d)", got)
	}
	h.boot(t, "acct-2")
	if got := h.google.count("fetchAdminControls"); got != 2 {
		t.Fatalf("second account not bootstrapped (%d)", got)
	}
	h.accounts.Reset("acct-1")
	h.boot(t, "acct-1")
	if got := h.google.count("fetchAdminControls"); got != 3 {
		t.Fatalf("reset account not bootstrapped again (%d)", got)
	}
}

func TestBootstrapFailuresAreLoggedNotFatal(t *testing.T) {
	h := newHarness(t)
	fail := func(int) int { return http.StatusInternalServerError }
	for _, label := range []string{"avatar", "loadCodeAssist", "fetchAdminControls", "fetchUserInfo", "fetchAvailableModels", "retrieveUserQuotaSummary", "listExperiments", "fetchConfig"} {
		h.google.status[label] = fail
	}
	st := h.boot(t, "acct-1")
	if st.Project() != ConsumerProject {
		t.Fatalf("project %q after a failed loadCodeAssist", st.Project())
	}
	if h.catalogs.Peek("acct-1") != nil {
		t.Fatal("catalog stored from a failed answer")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.logged) != 1 || strings.Contains(h.logged[0], "tok") {
		t.Fatalf("logged %q, want one line without the token", h.logged)
	}
}

// Without a userinfo email the sequence stops after the opening pair and the
// next use starts it again, as the relay does.
func TestUnidentifiedAccountIsRetried(t *testing.T) {
	h := newHarness(t)
	h.google.status["userinfo"] = func(n int) int {
		if n == 1 {
			return http.StatusUnauthorized
		}
		return 0
	}
	h.boot(t, "acct-1")
	if got := h.google.count("fetchAdminControls"); got != 0 {
		t.Fatalf("unidentified account bootstrapped (%d)", got)
	}
	h.boot(t, "acct-1")
	if got := h.google.count("fetchAdminControls"); got != 1 {
		t.Fatalf("account not bootstrapped on the next use (%d)", got)
	}
}

func TestACLOncePerTrajectory(t *testing.T) {
	h := newHarness(t)
	ss := NewSessions()
	first, _ := ss.Advance("c1", 1, true)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sess, _ := ss.Advance("c1", 1, false)
			h.accounts.WriteTrajectoryAcls(context.Background(), h.caller, sess)
		}()
	}
	wg.Wait()
	h.accounts.WriteTrajectoryAcls(context.Background(), h.caller, first)
	if got := h.google.count("writeTrajectoryAcls"); got != 1 {
		t.Fatalf("ACL sent %d times for one trajectory", got)
	}
	other, _ := ss.Advance("c2", 1, true)
	h.accounts.WriteTrajectoryAcls(context.Background(), h.caller, other)
	if got := h.google.count("writeTrajectoryAcls"); got != 2 {
		t.Fatalf("new trajectory: %d ACLs, want 2", got)
	}
}
