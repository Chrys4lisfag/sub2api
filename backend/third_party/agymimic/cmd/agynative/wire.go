package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// clientRequest is the Gemini generateContent body a client sends. Its
// generationConfig and toolConfig are not forwarded: agy sends a fixed
// generationConfig per SKU and no toolConfig.
type clientRequest struct {
	Contents          json.RawMessage `json:"contents"`
	SystemInstruction *struct {
		Parts json.RawMessage `json:"parts"`
	} `json:"systemInstruction"`
	Tools json.RawMessage `json:"tools"`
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
func skuGenerationConfig(s *sku) ordered {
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
func normalizeContents(raw json.RawMessage) (any, int, error) {
	contents, err := decodeShaped(raw, contentsShape)
	if err != nil {
		return nil, 0, fmt.Errorf("contents: %w", err)
	}
	turns, ok := contents.value.([]any)
	if !ok || len(turns) == 0 {
		return nil, 0, fmt.Errorf("contents: expected a non-empty array")
	}
	steps := 0
	for _, turn := range turns {
		content, _ := turn.(map[string]any)
		parts, _ := content["parts"].([]any)
		results := 0
		for _, part := range parts {
			if p, _ := part.(map[string]any); p["functionResponse"] != nil {
				results++
			}
		}
		if results > 0 && results == len(parts) {
			content["role"] = "model"
		}
		steps += max(results, 1)
	}
	return contents, steps, nil
}

// session is the per-conversation identity agy keeps for one agent run.
type session struct {
	agentID      string
	trajectoryID string
	sessionID    string
	step         int
	requests     int
	lastUsed     time.Time
}

type sessions struct {
	mu    sync.Mutex
	items map[string]*session
}

const sessionIdleLimit = 12 * time.Hour

func newSessions() *sessions { return &sessions{items: map[string]*session{}} }

// advance returns the IDs for the next request of the conversation named by
// key. The step never moves backwards, so a compacted or resent context still
// advances it. An empty key gets a one-off session.
func (ss *sessions) advance(key string, contextSteps int) (s session, requestIndex int) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	now := time.Now()
	for k, v := range ss.items {
		if now.Sub(v.lastUsed) > sessionIdleLimit {
			delete(ss.items, k)
		}
	}
	cur := ss.items[key]
	if cur == nil {
		cur = &session{agentID: uuid.NewString(), trajectoryID: uuid.NewString(), sessionID: newSessionID()}
		if key != "" {
			ss.items[key] = cur
		}
	}
	cur.step = max(contextSteps, cur.step+1)
	requestIndex = cur.requests
	cur.requests++
	cur.lastUsed = now
	return *cur, requestIndex
}

// newSessionID returns a random 19-digit decimal, the shape of agy's sessionId.
func newSessionID() string {
	low := new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
	span := new(big.Int).Sub(big.NewInt(1<<62), low)
	n, err := rand.Int(rand.Reader, span)
	if err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return n.Add(n, low).String()
}

// buildEnvelope wraps a client Gemini request in agy's agent envelope. Field
// order follows the capture: project, requestId, request, model, userAgent,
// requestType; and inside request: contents, systemInstruction, tools,
// labels, generationConfig, sessionId.
func buildEnvelope(project string, s *sku, req *clientRequest, ss *sessions, sessionKey string) ([]byte, error) {
	contents, steps, err := normalizeContents(req.Contents)
	if err != nil {
		return nil, err
	}
	tools, err := normalizeTools(req.Tools)
	if err != nil {
		return nil, err
	}
	sess, requestIndex := ss.advance(sessionKey, steps)

	isClaude := strconv.FormatBool(strings.HasPrefix(s.ID, "claude"))
	labels := ordered{
		{"cascade_id", sess.agentID},
		{"last_step_index", strconv.Itoa(sess.step - 1)},
		{"model_enum", s.ModelEnum},
		{"request_id", sess.trajectoryID + "-" + strconv.Itoa(requestIndex)},
		{"root_cascade_id", sess.agentID},
		{"trajectory_id", sess.trajectoryID},
		{"trajectory_source", "CORTEX_TRAJECTORY_SOURCE_CLI"},
		{"used_claude", isClaude},
		{"used_claude_conservative", isClaude},
		{"used_non_gemini_model", strconv.FormatBool(!strings.HasPrefix(s.ID, "gemini"))},
	}

	request := ordered{{"contents", contents}}
	if req.SystemInstruction != nil && len(req.SystemInstruction.Parts) > 0 {
		parts, err := decodeShaped(req.SystemInstruction.Parts, partsShape)
		if err != nil {
			return nil, fmt.Errorf("systemInstruction: %w", err)
		}
		request = append(request, field{"systemInstruction", ordered{{"role", "user"}, {"parts", parts}}})
	}
	if tools != nil {
		request = append(request, field{"tools", tools})
	}
	request = append(request,
		field{"labels", labels},
		field{"generationConfig", skuGenerationConfig(s)},
		field{"sessionId", sess.sessionID},
	)

	return encodeCanonical(ordered{
		{"project", project},
		{"requestId", fmt.Sprintf("agent/%s/%d/%s/%d", sess.agentID, time.Now().UnixMilli(), sess.trajectoryID, sess.step)},
		{"request", request},
		{"model", s.ID},
		{"userAgent", "antigravity"},
		{"requestType", "agent"},
	})
}
