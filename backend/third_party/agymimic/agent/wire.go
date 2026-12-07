// Twin: omp-agy-direct relay/cmd/agynative/wire.go; keep the two in step.
// Differences: exported names for the gateway, and Sessions sweeps idle
// conversations at most once a minute instead of on every request.

// Package agent sends Gemini requests the way agy's agent loop does: the
// `requestType: agent` envelope with its labels, protojson-like request bytes,
// agy's per-account start-up calls and a trajectory's writeTrajectoryAcls.
package agent

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Request is the Gemini generateContent body a client sends. Its
// generationConfig and toolConfig are not forwarded: agy sends a fixed
// generationConfig per SKU and no toolConfig. Only the thinking level is read,
// to pick the SKU.
type Request struct {
	Contents          json.RawMessage `json:"contents"`
	SystemInstruction *struct {
		Parts json.RawMessage `json:"parts"`
	} `json:"systemInstruction"`
	Tools            json.RawMessage `json:"tools"`
	GenerationConfig *struct {
		ThinkingConfig *struct {
			ThinkingLevel json.RawMessage `json:"thinkingLevel"`
		} `json:"thinkingConfig"`
	} `json:"generationConfig"`
}

// ParseRequest decodes a client Gemini request body.
func ParseRequest(body []byte) (*Request, error) {
	req := &Request{}
	if err := json.Unmarshal(body, req); err != nil {
		return nil, err
	}
	return req, nil
}

// BodyEffort maps generationConfig.thinkingConfig.thinkingLevel to an effort:
// the effort names in any case, `minimal` as low and the number 100 (agy's
// xhigh level) as xhigh. Anything else yields "".
func (req *Request) BodyEffort() string {
	if req.GenerationConfig == nil || req.GenerationConfig.ThinkingConfig == nil {
		return ""
	}
	return LevelEffort(req.GenerationConfig.ThinkingConfig.ThinkingLevel)
}

// LevelEffort is BodyEffort for one raw thinkingLevel value.
func LevelEffort(raw json.RawMessage) string {
	var level string
	if json.Unmarshal(raw, &level) == nil {
		switch level = strings.ToLower(strings.TrimSpace(level)); level {
		case "minimal":
			return "low"
		case "low", "medium", "high", "xhigh":
			return level
		}
		return ""
	}
	var number float64
	if json.Unmarshal(raw, &number) == nil && number == 100 {
		return "xhigh"
	}
	return ""
}

// FirstUserText is the text of the client's first user turn, its parts joined
// by a blank line.
func FirstUserText(raw json.RawMessage) string {
	var turns []struct {
		Role  string `json:"role"`
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	}
	if json.Unmarshal(raw, &turns) != nil {
		return ""
	}
	for _, turn := range turns {
		if turn.Role == "user" {
			texts := make([]string, 0, len(turn.Parts))
			for _, p := range turn.Parts {
				if p.Text != "" {
					texts = append(texts, p.Text)
				}
			}
			return strings.Join(texts, "\n\n")
		}
	}
	return ""
}

// Identity is the system instruction agy sends; upstream rejects other
// system prompts there, so a client's own prompt moves into the first user turn.
const Identity = `<identity>
You are Antigravity, a powerful agentic AI assistant designed by the Google Deepmind team.
You are working with a USER to solve their task.
The USER will send you requests, which you must always prioritize addressing. User requests are enclosed within <USER_REQUEST> tags.
</identity>`

// SkipSignature is the thoughtSignature Gemini accepts on a function call that
// carries none, such as one made by another model.
const SkipSignature = "skip_thought_signature_validator"

// reshapeSystem returns the systemInstruction parts to send. A client prompt
// other than Identity is moved to the front of the first user turn as one
// `<system_instructions>` part (a new leading user turn when the conversation
// starts otherwise) and Identity is sent in its place. A request already in
// that shape is left unchanged.
func reshapeSystem(req *Request, contents *shaped) (any, error) {
	identity := []any{ordered{{"text", Identity}}}
	if req.SystemInstruction == nil || len(req.SystemInstruction.Parts) == 0 || string(req.SystemInstruction.Parts) == "null" {
		return identity, nil
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(req.SystemInstruction.Parts, &parts); err != nil {
		return nil, fmt.Errorf("systemInstruction: %w", err)
	}
	texts := make([]string, 0, len(parts))
	for _, p := range parts {
		if p.Text != "" {
			texts = append(texts, p.Text)
		}
	}
	text := strings.Join(texts, "\n\n")
	switch strings.TrimSpace(text) {
	case Identity:
		return decodeShaped(req.SystemInstruction.Parts, partsShape)
	case "":
		return identity, nil
	}
	instructions := map[string]any{"text": "<system_instructions>\n" + text + "\n</system_instructions>"}
	turns, _ := contents.value.([]any)
	if first, _ := turns[0].(map[string]any); first != nil && first["role"] == "user" {
		firstParts, _ := first["parts"].([]any)
		first["parts"] = append([]any{instructions}, firstParts...)
	} else {
		contents.value = append([]any{map[string]any{"role": "user", "parts": []any{instructions}}}, turns...)
	}
	return identity, nil
}

// wireThinkingLevel is the value agy sends for a SKU's numbered level; the
// xhigh SKUs take the number itself.
func wireThinkingLevel(level int) any {
	switch level {
	case 1:
		return "LOW"
	case 2:
		return "MEDIUM"
	case 3:
		return "HIGH"
	default:
		return level
	}
}

// skuGenerationConfig is the whole generationConfig agy sends for a SKU.
func skuGenerationConfig(s *SKU) ordered {
	thinking := ordered{{"includeThoughts", true}}
	if s.ThinkingLevel != 0 {
		thinking = append(thinking, field{"thinkingLevel", wireThinkingLevel(s.ThinkingLevel)})
	} else if s.ThinkingBudget != nil {
		thinking = append(thinking, field{"thinkingBudget", *s.ThinkingBudget})
	}
	return ordered{{"maxOutputTokens", s.MaxOutputTokens}, {"thinkingConfig", thinking}}
}

// normalizeTools renames `parametersJsonSchema` to `parameters`, the only
// schema key agy sends, and drops an empty tool list.
func normalizeTools(raw json.RawMessage) (any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	tools, err := decodeShaped(raw, toolsShape)
	if err != nil {
		return nil, fmt.Errorf("tools: %w", err)
	}
	list, ok := tools.value.([]any)
	if !ok {
		return nil, fmt.Errorf("tools: expected an array")
	}
	if len(list) == 0 {
		return nil, nil
	}
	for _, tool := range list {
		entry, _ := tool.(map[string]any)
		decls, _ := entry["functionDeclarations"].([]any)
		for _, decl := range decls {
			d, _ := decl.(map[string]any)
			if schema, has := d["parametersJsonSchema"]; has {
				if _, both := d["parameters"]; !both {
					d["parameters"] = schema
				}
				delete(d, "parametersJsonSchema")
			}
		}
	}
	return tools, nil
}

// normalizeContents applies agy's conversation shape and returns the number of
// trajectory steps, counted the way agy numbers them: one per user turn, model
// turn and tool result.
//
// agy sends a tool result as a `model` turn; Gemini clients send it as `user`.
// A model function call without a thoughtSignature gets SkipSignature.
func normalizeContents(raw json.RawMessage) (shaped, int, error) {
	contents, err := decodeShaped(raw, contentsShape)
	if err != nil {
		return shaped{}, 0, fmt.Errorf("contents: %w", err)
	}
	turns, ok := contents.value.([]any)
	if !ok || len(turns) == 0 {
		return shaped{}, 0, fmt.Errorf("contents: expected a non-empty array")
	}
	steps := 0
	for _, turn := range turns {
		content, _ := turn.(map[string]any)
		parts, _ := content["parts"].([]any)
		fromModel := content["role"] == "model"
		results := 0
		for _, part := range parts {
			p, _ := part.(map[string]any)
			if p["functionResponse"] != nil {
				results++
			}
			if fromModel && p["functionCall"] != nil {
				if sig, _ := p["thoughtSignature"].(string); sig == "" {
					p["thoughtSignature"] = SkipSignature
				}
			}
		}
		if results > 0 && results == len(parts) {
			content["role"] = "model"
		}
		steps += max(results, 1)
	}
	return contents, steps, nil
}

// Session is the per-conversation identity agy keeps for one agent run.
type Session struct {
	AgentID      string
	TrajectoryID string
	SessionID    string
	// ExecutionID names the user prompt being answered; LastExecutionID the
	// one answered before it, which agy sends as label last_execution_id from
	// the second prompt of a conversation on.
	ExecutionID     string
	LastExecutionID string
	Step            int
	// NewPrompt marks a request answering a fresh user turn rather than a
	// tool result (false for the tool-call continuations of one execution).
	NewPrompt bool
	requests  int
	lastUsed  time.Time
	// ACL sends the trajectory's writeTrajectoryAcls once; the trajectory's
	// other requests wait until it has answered.
	ACL *sync.Once
}

// Sessions holds the conversations of a process, each under its own key.
type Sessions struct {
	mu        sync.Mutex
	items     map[string]*Session
	idleLimit time.Duration
	swept     time.Time
	now       func() time.Time
}

// SessionIdleLimit is how long an unused conversation is kept.
const SessionIdleLimit = 12 * time.Hour

// sweepInterval bounds how often Advance scans for idle conversations.
const sweepInterval = time.Minute

// NewSessions returns an empty conversation store.
func NewSessions() *Sessions {
	return &Sessions{items: map[string]*Session{}, idleLimit: SessionIdleLimit, now: time.Now}
}

// Advance returns the IDs for the next request of the conversation named by
// key. The step never moves backwards, so a compacted or resent context still
// advances it. newPrompt marks a request answering a new user turn rather than
// a tool result. An empty key gets a one-off session.
func (ss *Sessions) Advance(key string, contextSteps int, newPrompt bool) (s Session, requestIndex int) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	now := ss.now()
	if now.Sub(ss.swept) >= sweepInterval {
		ss.swept = now
		for k, v := range ss.items {
			if now.Sub(v.lastUsed) > ss.idleLimit {
				delete(ss.items, k)
			}
		}
	}
	cur := ss.items[key]
	if cur != nil && now.Sub(cur.lastUsed) > ss.idleLimit {
		cur = nil
	}
	if cur == nil {
		cur = &Session{
			AgentID: uuid.NewString(), TrajectoryID: uuid.NewString(), SessionID: NewSessionID(),
			ExecutionID: uuid.NewString(), ACL: &sync.Once{},
		}
		if key != "" {
			ss.items[key] = cur
		}
	} else if newPrompt {
		cur.LastExecutionID, cur.ExecutionID = cur.ExecutionID, uuid.NewString()
	}
	cur.Step = max(contextSteps, cur.Step+1)
	requestIndex = cur.requests
	cur.requests++
	cur.lastUsed = now
	return *cur, requestIndex
}

// DropPrefix forgets every conversation whose key starts with prefix.
func (ss *Sessions) DropPrefix(prefix string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	for k := range ss.items {
		if strings.HasPrefix(k, prefix) {
			delete(ss.items, k)
		}
	}
}

// Len reports how many conversations are kept.
func (ss *Sessions) Len() int {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return len(ss.items)
}

// NewSessionID returns a random non-zero signed 64-bit decimal, the shape of
// agy's sessionId: captures hold negative (20 characters) and positive values.
func NewSessionID() string {
	var b [8]byte
	for {
		_, _ = rand.Read(b[:])
		if n := int64(binary.LittleEndian.Uint64(b[:])); n != 0 {
			return strconv.FormatInt(n, 10)
		}
	}
}

// BuildEnvelope wraps a client Gemini request in agy's agent envelope and
// returns it with the session it advanced. Field order follows the capture:
// project, requestId, request, model, userAgent, requestType; and inside
// request: contents, systemInstruction, tools, labels, generationConfig,
// sessionId.
func BuildEnvelope(project string, s *SKU, req *Request, ss *Sessions, sessionKey string) ([]byte, Session, error) {
	contents, steps, err := normalizeContents(req.Contents)
	if err != nil {
		return nil, Session{}, err
	}
	turns, _ := contents.value.([]any)
	last, _ := turns[len(turns)-1].(map[string]any)
	newPrompt := last["role"] == "user"
	system, err := reshapeSystem(req, &contents)
	if err != nil {
		return nil, Session{}, err
	}
	tools, err := normalizeTools(req.Tools)
	if err != nil {
		return nil, Session{}, err
	}
	sess, requestIndex := ss.Advance(sessionKey, steps, newPrompt)
	sess.NewPrompt = newPrompt
	isClaude := strconv.FormatBool(strings.HasPrefix(s.ID, "claude"))
	labels := ordered{{"cascade_id", sess.AgentID}}
	if sess.LastExecutionID != "" {
		labels = append(labels, field{"last_execution_id", sess.LastExecutionID})
	}
	labels = append(labels,
		field{"last_step_index", strconv.Itoa(sess.Step - 1)},
		field{"model_enum", s.ModelEnum},
		field{"request_id", sess.TrajectoryID + "-" + strconv.Itoa(requestIndex)},
		field{"root_cascade_id", sess.AgentID},
		field{"trajectory_id", sess.TrajectoryID},
		field{"trajectory_source", "CORTEX_TRAJECTORY_SOURCE_CLI"},
		field{"used_claude", isClaude},
		field{"used_claude_conservative", isClaude},
		field{"used_non_gemini_model", strconv.FormatBool(!strings.HasPrefix(s.ID, "gemini"))},
	)

	request := ordered{
		{"contents", contents},
		{"systemInstruction", ordered{{"role", "user"}, {"parts", system}}},
	}
	if tools != nil {
		request = append(request, field{"tools", tools})
	}
	request = append(request,
		field{"labels", labels},
		field{"generationConfig", skuGenerationConfig(s)},
		field{"sessionId", sess.SessionID},
	)

	payload, err := encodeCanonical(ordered{
		{"project", project},
		{"requestId", fmt.Sprintf("agent/%s/%d/%s/%d", sess.AgentID, time.Now().UnixMilli(), sess.TrajectoryID, sess.Step)},
		{"request", request},
		{"model", s.ID},
		{"userAgent", "antigravity"},
		{"requestType", "agent"},
	})
	return payload, sess, err
}
