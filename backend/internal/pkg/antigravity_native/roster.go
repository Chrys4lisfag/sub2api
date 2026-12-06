package antigravity_native

import (
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
)

// The model families antigravity_native serves: exactly what agy.exe 1.5.25
// offers (`agy models`, and the `groupedModels` of fetchAvailableModels,
// 2026-12-06). Upstream only has the per-effort IDs `<family>-<effort>`; the
// bare family name is a gateway alias resolved to one of them and never sent.
// gemini-3.8-flash, gemini-4-argon, gpt-oss-120b and every older Gemini and
// Claude ID answered 404 on all production accounts that day and are not
// served.
//
// The per-tier values below are a fallback used only while an account's own
// fetchAvailableModels catalog is not loaded: model enum, output limit and
// thinking level as three different accounts' catalogs reported them on
// 2026-12-06 (identical across accounts). Once loaded, the account's catalog
// is authoritative.

// Tier is one upstream wire model.
type Tier struct {
	ID              string // wire ID, e.g. "gemini-4-neon-high"
	Effort          string // low | medium | high | xhigh
	DisplayName     string
	ModelEnum       string
	MaxOutputTokens int
	ThinkingLevel   int // 1 low, 2 medium, 3 high, 100 xhigh
}

// Family is one single-name model and its tiers, lowest effort first.
type Family struct {
	ID          string
	DisplayName string
	Tiers       []Tier
}

// effortLevels maps an effort to agy's numbered thinking level.
var effortLevels = map[string]int{"low": 1, "medium": 2, "high": 3, "xhigh": 100}

// effortOrder ranks efforts, lowest first.
var effortOrder = []string{"low", "medium", "high", "xhigh"}

func family(id, name string, maxOutput int, enums ...[2]string) Family {
	f := Family{ID: id, DisplayName: name}
	for _, e := range enums {
		effort, enum := e[0], e[1]
		label := strings.ToUpper(effort[:1]) + effort[1:]
		if effort == "xhigh" {
			label = "XHigh"
		}
		f.Tiers = append(f.Tiers, Tier{
			ID: id + "-" + effort, Effort: effort, DisplayName: name + " (" + label + ")",
			ModelEnum: enum, MaxOutputTokens: maxOutput, ThinkingLevel: effortLevels[effort],
		})
	}
	return f
}

var families = []Family{
	family("gemini-4-neon", "Gemini 4 Neon", 262144,
		[2]string{"low", "MODEL_PLACEHOLDER_M534"}, [2]string{"medium", "MODEL_PLACEHOLDER_M533"},
		[2]string{"high", "MODEL_PLACEHOLDER_M532"}, [2]string{"xhigh", "MODEL_PLACEHOLDER_M535"}),
	family("gemini-4-hydrogen", "Gemini 4 Hydrogen", 262144,
		[2]string{"low", "MODEL_PLACEHOLDER_M527"}, [2]string{"medium", "MODEL_PLACEHOLDER_M526"},
		[2]string{"high", "MODEL_PLACEHOLDER_M525"}, [2]string{"xhigh", "MODEL_PLACEHOLDER_M528"}),
	family("gemini-4-carbon", "Gemini 4 Carbon", 262144,
		[2]string{"low", "MODEL_PLACEHOLDER_M438"}, [2]string{"medium", "MODEL_PLACEHOLDER_M437"},
		[2]string{"high", "MODEL_PLACEHOLDER_M427"}),
	family("claude-opus-5-5", "Claude Opus 5.5", 128000,
		[2]string{"low", "MODEL_PLACEHOLDER_M400"}, [2]string{"medium", "MODEL_PLACEHOLDER_M401"},
		[2]string{"high", "MODEL_PLACEHOLDER_M402"}),
	family("claude-sonnet-5-5", "Claude Sonnet 5.5", 128000,
		[2]string{"low", "MODEL_PLACEHOLDER_M403"}, [2]string{"medium", "MODEL_PLACEHOLDER_M404"},
		[2]string{"high", "MODEL_PLACEHOLDER_M405"}),
}

// NormalizeModelID lowercases a model name and strips a "models/" prefix.
func NormalizeModelID(model string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimSpace(model), "models/"))
}

// Families returns the served families in picker order.
func Families() []Family {
	return append([]Family(nil), families...)
}

// LookupFamily finds a family by its single name.
func LookupFamily(model string) (Family, bool) {
	id := NormalizeModelID(model)
	for _, f := range families {
		if f.ID == id {
			return f, true
		}
	}
	return Family{}, false
}

// LookupTier finds an exact wire model and its family.
func LookupTier(model string) (Family, Tier, bool) {
	id := NormalizeModelID(model)
	for _, f := range families {
		if !strings.HasPrefix(id, f.ID+"-") {
			continue
		}
		for _, t := range f.Tiers {
			if t.ID == id {
				return f, t, true
			}
		}
	}
	return Family{}, Tier{}, false
}

// IsServed reports whether model is a served family name or wire model.
func IsServed(model string) bool {
	if _, ok := LookupFamily(model); ok {
		return true
	}
	_, _, ok := LookupTier(model)
	return ok
}

// NormalizeEffort maps the effort spellings clients send onto agy's efforts:
// any case, "minimal" as low, "max" and the number 100 as xhigh. Anything
// else yields "".
func NormalizeEffort(effort string) string {
	switch e := strings.ToLower(strings.TrimSpace(effort)); e {
	case "minimal":
		return "low"
	case "max", "100":
		return "xhigh"
	case "low", "medium", "high", "xhigh":
		return e
	}
	return ""
}

// ResolveModel maps a client model and effort to the wire model sent
// upstream. An exact wire model is honored as given; a family name takes the
// requested effort, clamped to the family's nearest tier (a lower one first),
// and medium when no effort is given. ok is false for any other name.
func ResolveModel(model, effort string) (wire string, ok bool) {
	if _, t, found := LookupTier(model); found {
		return t.ID, true
	}
	f, found := LookupFamily(model)
	if !found {
		return "", false
	}
	return f.ID + "-" + f.nearestEffort(NormalizeEffort(effort)), true
}

func (f Family) has(effort string) bool {
	for _, t := range f.Tiers {
		if t.Effort == effort {
			return true
		}
	}
	return false
}

func (f Family) nearestEffort(effort string) string {
	at := -1
	for i, e := range effortOrder {
		if e == effort {
			at = i
		}
	}
	if at < 0 {
		return "medium"
	}
	for i := at; i >= 0; i-- {
		if f.has(effortOrder[i]) {
			return effortOrder[i]
		}
	}
	for i := at + 1; i < len(effortOrder); i++ {
		if f.has(effortOrder[i]) {
			return effortOrder[i]
		}
	}
	return "medium"
}

// PublicModelIDs lists every name a client may request: each family's single
// name followed by its wire models.
func PublicModelIDs() []string {
	ids := make([]string, 0, 32)
	for _, f := range families {
		ids = append(ids, f.ID)
		for _, t := range f.Tiers {
			ids = append(ids, t.ID)
		}
	}
	return ids
}

// FamilyNames lists the single names, for messages.
func FamilyNames() []string {
	names := make([]string, len(families))
	for i, f := range families {
		names[i] = f.ID
	}
	return names
}

// rosterCreatedAt is when this roster was taken from agy 1.5.25.
const rosterCreatedAt = "2026-12-06T00:00:00Z"

// ClaudeModels is the roster in the Anthropic /v1/models shape.
func ClaudeModels() []antigravity.ClaudeModel {
	out := make([]antigravity.ClaudeModel, 0, 32)
	for _, f := range families {
		out = append(out, antigravity.ClaudeModel{ID: f.ID, Type: "model", DisplayName: f.DisplayName, CreatedAt: rosterCreatedAt})
		for _, t := range f.Tiers {
			out = append(out, antigravity.ClaudeModel{ID: t.ID, Type: "model", DisplayName: t.DisplayName, CreatedAt: rosterCreatedAt})
		}
	}
	return out
}

var geminiMethods = []string{"generateContent", "streamGenerateContent"}

// GeminiModels is the roster in the Gemini /v1beta/models shape.
func GeminiModels() antigravity.GeminiModelsListResponse {
	out := antigravity.GeminiModelsListResponse{Models: make([]antigravity.GeminiModel, 0, 32)}
	for _, f := range families {
		out.Models = append(out.Models, antigravity.GeminiModel{Name: "models/" + f.ID, DisplayName: f.DisplayName, SupportedGenerationMethods: geminiMethods})
		for _, t := range f.Tiers {
			out.Models = append(out.Models, antigravity.GeminiModel{Name: "models/" + t.ID, DisplayName: t.DisplayName, SupportedGenerationMethods: geminiMethods})
		}
	}
	return out
}

// GeminiModel is one served model in the Gemini /v1beta/models/{model} shape;
// false when the name is not served.
func GeminiModel(model string) (antigravity.GeminiModel, bool) {
	if f, ok := LookupFamily(model); ok {
		return antigravity.GeminiModel{Name: "models/" + f.ID, DisplayName: f.DisplayName, SupportedGenerationMethods: geminiMethods}, true
	}
	if _, t, ok := LookupTier(model); ok {
		return antigravity.GeminiModel{Name: "models/" + t.ID, DisplayName: t.DisplayName, SupportedGenerationMethods: geminiMethods}, true
	}
	return antigravity.GeminiModel{}, false
}
