// Twin: omp-agy-direct relay/cmd/agynative/bootstrap.go (and writeTrajectoryAcls
// from server.go); keep the two in step. Differences: the gateway knows which
// account it acts for, so accounts are keyed by the caller's account key
// instead of by access token and userinfo email, and a rotated access token is
// not identified again; the account's project comes from the bootstrap's own
// first loadCodeAssist answer.

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	I "github.com/koval/agymimic/internal"
)

// Account bootstrap: the calls real agy 1.5.25 makes after start, before its
// first generation (captured 2026-12-06; play.googleapis.com telemetry is not
// sent). Arrows are sequence points; calls on one line run in parallel:
//
//	userinfo (+ avatar once it answers) | loadCodeAssist
//	→ fetchAdminControls | fetchUserInfo | fetchAvailableModels | retrieveUserQuotaSummary
//	→ loadCodeAssist
//	→ userinfo (+ avatar) | listExperiments | fetchUserInfo
//	→ loadCodeAssist | fetchConfig | fetchConfig
//
// It runs once per process per account, on the account's first use;
// generation waits for it. Its fetchAvailableModels fills the catalog cache.

// LoadCodeAssistBody is the exact body agy posts to loadCodeAssist.
const LoadCodeAssistBody = `{"metadata":{"ideType":"ANTIGRAVITY"}}`

// ConsumerProject is the project agy sends for a personal Google account:
// loadCodeAssist answered it as cloudaicompanionProject for every account
// captured (free, Pro and Ultra tiers, 2026-11-28 and 2026-12-06).
const ConsumerProject = "aicode-consumers"

const (
	// BootstrapTimeout bounds one account's start-up sequence.
	BootstrapTimeout = time.Minute
	// Freshness is how long the bootstrap's quota and loadCodeAssist answers
	// are reused instead of asking again.
	Freshness = time.Minute
)

// Caller sends one account's requests: its HTTP client (proxy and agy
// transport) and a source of fresh access tokens.
type Caller struct {
	Name  string // names the account in logs; never a credential
	HTTP  *http.Client
	Token func(ctx context.Context) (string, error)
}

// AccountState is one account's bootstrap.
type AccountState struct {
	key   string
	ready chan struct{} // closed once models and quota have answered
	done  chan struct{} // closed once the whole bootstrap has run

	mu      sync.Mutex
	project string
	quota   []byte
	quotaAt time.Time
	load    []byte
	loadAt  time.Time
	tier    string // loadCodeAssist paidTier.id, for telemetry ("" until seen)
	region  string // fetchUserInfo regionCode, for telemetry ("" until seen)
	startup *sync.Once
}

// Ready is closed once the bootstrap's models and quota calls answered.
func (st *AccountState) Ready() <-chan struct{} { return st.ready }

// Done is closed once the whole bootstrap ran (or gave up).
func (st *AccountState) Done() <-chan struct{} { return st.done }

// Project is the project loadCodeAssist named, ConsumerProject until or
// unless it named one.
func (st *AccountState) Project() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.project == "" {
		return ConsumerProject
	}
	return st.project
}

// Named is the project loadCodeAssist named, "" until or unless it named one.
func (st *AccountState) Named() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.project
}

// FreshQuota returns the bootstrap's quota summary while it is fresh.
func (st *AccountState) FreshQuota() []byte {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.quota == nil || time.Since(st.quotaAt) > Freshness {
		return nil
	}
	return st.quota
}

// FreshLoadCodeAssist returns the latest loadCodeAssist answer while it is fresh.
func (st *AccountState) FreshLoadCodeAssist() []byte {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.load == nil || time.Since(st.loadAt) > Freshness {
		return nil
	}
	return st.load
}

func (st *AccountState) noteLoad(r CallResult) {
	if r.Err != nil || r.Status != http.StatusOK {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	st.load, st.loadAt = r.Body, time.Now()
	if st.project == "" {
		st.project = ProjectFromLoadCodeAssist(r.Body)
	}
}

// TierRegion returns the telemetry fields the bootstrap observed so far
// ("" until it did, exactly like the real CLI's first batch). Tier is the
// loadCodeAssist paidTier.id; region the fetchUserInfo regionCode.
func (st *AccountState) TierRegion() (tier, region string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.tier, st.region
}

// noteTier records the tier a loadCodeAssist answer named (first one wins,
// like the relay's parseTier).
func (st *AccountState) noteTier(body []byte) {
	var out struct {
		PaidTier *struct {
			ID string `json:"id"`
		} `json:"paidTier"`
	}
	if json.Unmarshal(body, &out) != nil || out.PaidTier == nil || out.PaidTier.ID == "" {
		return
	}
	st.mu.Lock()
	if st.tier == "" {
		st.tier = out.PaidTier.ID
	}
	st.mu.Unlock()
}

// noteRegion records the region a fetchUserInfo answer named (first wins).
func (st *AccountState) noteRegion(body []byte) {
	var out struct {
		RegionCode string `json:"regionCode"`
	}
	if json.Unmarshal(body, &out) != nil || out.RegionCode == "" {
		return
	}
	st.mu.Lock()
	if st.region == "" {
		st.region = out.RegionCode
	}
	st.mu.Unlock()
}

// StartupOnce returns the once-per-process start-up batch guard of this
// bootstrap state (created on first use).
func (st *AccountState) StartupOnce() *sync.Once {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.startup == nil {
		st.startup = &sync.Once{}
	}
	return st.startup
}

// ProjectFromLoadCodeAssist reads cloudaicompanionProject (a string or an
// object with an id), "" when the answer names none.
func ProjectFromLoadCodeAssist(body []byte) string {
	var out struct {
		Project json.RawMessage `json:"cloudaicompanionProject"`
	}
	if json.Unmarshal(body, &out) != nil || len(out.Project) == 0 {
		return ""
	}
	var id string
	if json.Unmarshal(out.Project, &id) == nil {
		return strings.TrimSpace(id)
	}
	var object struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(out.Project, &object) == nil {
		return strings.TrimSpace(object.ID)
	}
	return ""
}

// Accounts runs and remembers the bootstraps of a process.
type Accounts struct {
	catalogs  *Catalogs
	note      func(body []byte)
	logf      func(format string, a ...any)
	onCatalog func(key string, c *Catalog)

	mu    sync.Mutex
	byKey map[string]*AccountState
}

// NewAccounts returns an empty bootstrap registry. note sees every failed
// answer's body (to spot a rejected agy version); onCatalog is told each
// catalog the bootstrap stores. Either may be nil.
func NewAccounts(cats *Catalogs, note func([]byte), logf func(string, ...any), onCatalog func(string, *Catalog)) *Accounts {
	if note == nil {
		note = func([]byte) {}
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	if onCatalog == nil {
		onCatalog = func(string, *Catalog) {}
	}
	return &Accounts{catalogs: cats, note: note, logf: logf, onCatalog: onCatalog, byKey: map[string]*AccountState{}}
}

// Ensure returns the account's bootstrap, starting it on first sight. The
// bootstrap runs detached from the caller's context.
func (as *Accounts) Ensure(key string, c Caller) *AccountState {
	as.mu.Lock()
	defer as.mu.Unlock()
	if st := as.byKey[key]; st != nil {
		return st
	}
	st := &AccountState{key: key, ready: make(chan struct{}), done: make(chan struct{})}
	as.byKey[key] = st
	go as.run(st, c)
	return st
}

// Peek returns the account's bootstrap without starting one.
func (as *Accounts) Peek(key string) *AccountState {
	as.mu.Lock()
	defer as.mu.Unlock()
	return as.byKey[key]
}

// Reset forgets the account's bootstrap so its next use runs it again.
func (as *Accounts) Reset(key string) {
	as.mu.Lock()
	defer as.mu.Unlock()
	delete(as.byKey, key)
}

// forget drops st unless a newer bootstrap already replaced it.
func (as *Accounts) forget(st *AccountState) {
	as.mu.Lock()
	defer as.mu.Unlock()
	if as.byKey[st.key] == st {
		delete(as.byKey, st.key)
	}
}

// run is the relay's identify followed by its bootstrap. When userinfo does
// not answer with an email the sequence stops after the opening pair and the
// next use starts it again, as the relay does.
func (as *Accounts) run(st *AccountState, c Caller) {
	ctx, cancel := context.WithTimeout(context.Background(), BootstrapTimeout)
	token, err := c.Token(ctx)
	if err != nil {
		cancel()
		as.forget(st)
		as.logf("%s: account bootstrap skipped: token: %v", c.Name, err)
		close(st.ready)
		close(st.done)
		return
	}
	firstLoad := make(chan CallResult, 1)
	go func() { firstLoad <- Post(ctx, c.HTTP, token, I.PathLoadCodeAssist, []byte(LoadCodeAssistBody)) }()
	info := userinfo(ctx, c.HTTP, token)
	if info.Err != nil || info.Status != http.StatusOK || info.email == "" {
		as.forget(st)
		as.logf("%s: account bootstrap skipped: userinfo %s", c.Name, info.Outcome())
		close(st.ready)
		close(st.done)
		go func() {
			if r := <-firstLoad; r.Err == nil {
				st.noteLoad(r)
			}
			cancel()
		}()
		return
	}
	defer cancel()
	as.bootstrap(ctx, c, token, st, info, firstLoad)
}

func (as *Accounts) bootstrap(ctx context.Context, c Caller, token string, st *AccountState, info userinfoResult, firstLoad <-chan CallResult) {
	var failed []string
	var failMu sync.Mutex
	record := func(r CallResult) CallResult {
		if r.Err != nil || r.Status != http.StatusOK {
			as.note(r.Body)
			failMu.Lock()
			failed = append(failed, r.Label+" "+r.Outcome())
			failMu.Unlock()
		}
		return r
	}
	post := func(path string, body []byte) func() CallResult {
		return func() CallResult { return record(Post(ctx, c.HTTP, token, path, body)) }
	}
	loadCodeAssist := func() CallResult {
		r := record(Post(ctx, c.HTTP, token, I.PathLoadCodeAssist, []byte(LoadCodeAssistBody)))
		st.noteLoad(r)
		st.noteTier(r.Body)
		return r
	}
	fetchConfig := func() CallResult { return record(fetchConfig(ctx, c.HTTP, token)) }

	firstAvatar := startAll(func() CallResult { return record(avatar(ctx, c.HTTP, info.picture)) })
	first := record(<-firstLoad)
	st.noteLoad(first)
	project, _ := json.Marshal(struct {
		Project string `json:"project"`
	}{st.Project()})

	fetchUserInfo := func() CallResult {
		r := post(I.PathFetchUserInfo, project)()
		st.noteRegion(r.Body)
		return r
	}

	results := runAll(
		post(I.PathFetchAdminControls, project),
		fetchUserInfo,
		post(I.PathFetchAvailableModels, project),
		post(I.PathRetrieveUserQuotaSummary, project),
	)
	if models := results[2]; models.Err == nil && models.Status == http.StatusOK {
		if cat, err := as.catalogs.Store(st.key, models.Body); err != nil {
			failMu.Lock()
			failed = append(failed, "fetchAvailableModels "+err.Error())
			failMu.Unlock()
		} else {
			as.onCatalog(st.key, cat)
		}
	}
	if quota := results[3]; quota.Err == nil && quota.Status == http.StatusOK {
		st.mu.Lock()
		st.quota, st.quotaAt = quota.Body, time.Now()
		st.mu.Unlock()
	}
	close(st.ready)

	loadCodeAssist()
	runAll(
		func() CallResult {
			again := record(userinfo(ctx, c.HTTP, token).CallResult)
			record(avatar(ctx, c.HTTP, info.picture))
			return again
		},
		post(I.PathListExperiments, project),
		fetchUserInfo,
	)
	runAll(loadCodeAssist, fetchConfig, fetchConfig)
	<-firstAvatar
	close(st.done)

	if len(failed) > 0 {
		as.logf("%s: account bootstrap: %d call(s) failed: %s", c.Name, len(failed), strings.Join(failed, "; "))
	}
}

// WriteTrajectoryAcls sends agy's ACL call for a new trajectory, once, and
// returns when it has answered; a failure is logged and does not stop the
// generation.
func (as *Accounts) WriteTrajectoryAcls(ctx context.Context, c Caller, sess Session) {
	sess.ACL.Do(func() {
		token, err := c.Token(ctx)
		if err != nil {
			as.logf("%s: writeTrajectoryAcls: token: %v", c.Name, err)
			return
		}
		body, _ := json.Marshal(struct {
			TrajectoryID string `json:"trajectoryId"`
		}{sess.TrajectoryID})
		r := Post(ctx, c.HTTP, token, I.PathWriteTrajectoryAcls, body)
		if r.Err != nil || r.Status != http.StatusOK {
			as.note(r.Body)
			if !errors.Is(r.Err, context.Canceled) {
				as.logf("%s: writeTrajectoryAcls: %s", c.Name, r.Outcome())
			}
		}
	})
}

// CallResult is one upstream answer, read whole.
type CallResult struct {
	Label  string
	Status int
	Body   []byte
	Err    error
}

// Outcome describes the answer for logs: the error or the HTTP status.
func (r CallResult) Outcome() string {
	if r.Err != nil {
		return r.Err.Error()
	}
	return fmt.Sprintf("HTTP %d", r.Status)
}

func do(httpc *http.Client, req *http.Request, label string) CallResult {
	resp, err := httpc.Do(req)
	if err != nil {
		return CallResult{Label: label, Err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return CallResult{Label: label, Status: resp.StatusCode, Body: body, Err: err}
}

func pathLabel(path string) string {
	_, name, _ := strings.Cut(path, ":")
	name, _, _ = strings.Cut(name, "?")
	return name
}

// Post sends a daily-cloudcode-pa v1internal POST with agy's headers.
func Post(ctx context.Context, httpc *http.Client, token, path string, body []byte) CallResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, I.EndpointDaily+path, bytes.NewReader(body))
	if err != nil {
		return CallResult{Label: pathLabel(path), Err: err}
	}
	I.SetAntigravityHeaders(req, token, "")
	return do(httpc, req, pathLabel(path))
}

// fetchConfig sends agy's fetchConfig: its User-Agent and Authorization, no body.
func fetchConfig(ctx context.Context, httpc *http.Client, token string) CallResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, I.AICodeFetchConfigURL, nil)
	if err != nil {
		return CallResult{Label: "fetchConfig", Err: err}
	}
	req.Header.Set("User-Agent", I.AntigravityUA(""))
	req.Header.Set("Authorization", "Bearer "+token)
	return do(httpc, req, "fetchConfig")
}

type userinfoResult struct {
	CallResult
	email   string
	picture string
}

// userinfo reads the account as agy does: Go's default User-Agent, no other
// header but Authorization.
func userinfo(ctx context.Context, httpc *http.Client, token string) userinfoResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, I.GoogleUserInfoV2, nil)
	if err != nil {
		return userinfoResult{CallResult: CallResult{Label: "userinfo", Err: err}}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	out := userinfoResult{CallResult: do(httpc, req, "userinfo")}
	if out.Err == nil && out.Status == http.StatusOK {
		var info struct {
			Email   string `json:"email"`
			Picture string `json:"picture"`
		}
		if json.Unmarshal(out.Body, &info) == nil {
			out.email, out.picture = info.Email, info.Picture
		}
	}
	return out
}

// avatar downloads the userinfo picture as agy does, without credentials. A
// picture URL that is not an https URL on the avatar host is not fetched.
func avatar(ctx context.Context, httpc *http.Client, picture string) CallResult {
	u, err := url.Parse(picture)
	if err != nil || u.Scheme != "https" || u.Host != I.AvatarHost {
		return CallResult{Label: "avatar", Status: http.StatusOK}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, picture, nil)
	if err != nil {
		return CallResult{Label: "avatar", Err: err}
	}
	return do(httpc, req, "avatar")
}

// runAll runs the calls in parallel and returns their results in order.
func runAll(calls ...func() CallResult) []CallResult {
	out := make([]CallResult, len(calls))
	var wg sync.WaitGroup
	for i, call := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = call()
		}()
	}
	wg.Wait()
	return out
}

// startAll starts the calls and returns a channel closed once all finished.
func startAll(calls ...func() CallResult) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		runAll(calls...)
		close(done)
	}()
	return done
}

// WaitFor blocks until ch closes; false when ctx ends first.
func WaitFor(ctx context.Context, ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	case <-ctx.Done():
		return false
	}
}
